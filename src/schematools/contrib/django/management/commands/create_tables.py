from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable

from django.core.management import BaseCommand, CommandError
from django.db import DatabaseError, connection, router, transaction

from schematools.contrib.django.factories import DjangoModelFactory
from schematools.contrib.django.models import Dataset, DatasetTable
from schematools.contrib.django.projections import GraphModelFactory, db_table
from schematools.db.layout import plan_layout
from schematools.db.migration_planning import Deployment, TableOptions, TablePlan, TablePlanner
from schematools.domain.graph import DatabaseGraphRepository
from schematools.domain.graph.changes import compare_graphs
from schematools.naming import to_snake_case


class Command(BaseCommand):
    help = "Create the tables based on the uploaded Amsterdam schema's."
    requires_system_checks = []  # don't test URLs (which create models)

    def add_arguments(self, parser):
        parser.add_argument(
            "--skip",
            dest="skip",
            nargs="*",
            help="Schemas that need to be skipped",
        )

    def handle(self, *args, **options):
        """Use the import planner so standalone creation uses the same table names and mappings."""
        skip = options.get("skip")
        graph = DatabaseGraphRepository().materialize()
        layout = plan_layout(graph)
        rows = {row.name: row for row in Dataset.objects.db_enabled()}
        selected = [
            dataset_id for dataset_id in graph.datasets if to_snake_case(dataset_id) in rows
        ]
        planner = TablePlanner(None, TableOptions(migrate=False, create=True))
        plan = planner.plan(
            layout,
            compare_graphs(None, graph, selected),
            {dataset_id: Deployment() for dataset_id in selected},
        )
        create_tables(self, [plan], allow_unmanaged=True, skip=skip)


def create_tables(
    command: BaseCommand,
    plans: Iterable[TablePlan],
    allow_unmanaged: bool = False,
    skip: list[str] | None = None,
) -> None:
    """Create tables after migrations and resets to keep operations in the right order.

    Skip views and models the database router or deployment settings exclude. Ignore
    already-existing-table errors so the command can be run again safely.
    """
    command.stdout.write("Creating tables")
    models = []
    skipped = set(skip or ())
    catalog = {row.name: row for row in Dataset.objects.all()}
    # Build complete reference context, but only selected creations become DDL targets.
    for plan in plans:
        factory = GraphModelFactory(plan.incoming)
        context = {binding: factory.build_model(binding) for binding in plan.incoming.bindings}
        for creation in plan.creations:
            binding = creation.binding
            if not creation.deployment.enable_db or to_snake_case(binding[0]) in skipped:
                continue
            context[binding]._dataset = catalog[to_snake_case(binding[0])]
            models.append((context[binding], plan.incoming.table(*binding)))

    errors = 0
    created = set()
    with connection.schema_editor() as schema_editor:
        for model, physical in models:
            if physical.origin.table.derived_from:
                command.stdout.write(f"  Skipping view: {physical.name}")
                continue
            if not router.allow_migrate_model(model._meta.app_label, model):
                command.stdout.write(f"  Skipping externally managed table: {physical.name}")
                continue
            if not allow_unmanaged and not model._meta.can_migrate(connection):
                command.stderr.write(f"  Skipping non-managed model: {db_table(physical)}")
                continue
            try:
                with transaction.atomic():
                    schema_editor.create_model(model)
            except (DatabaseError, ValueError) as exc:
                command.stderr.write(f"  Cannot create table {db_table(physical)}: {exc}")
                if not re.search(r'relation "[^"]+" already exists', str(exc)):
                    errors += 1
            else:
                command.stdout.write(f"* Created table {db_table(physical)}")
                created.add(db_table(physical))
    recreated = DatasetTable.objects.filter(db_table__in=created, delete_date__isnull=False)
    if recreated.exists():
        command.stdout.write(
            "* Setting delete date for recreated tables "
            f"{', '.join(recreated.values_list('db_table', flat=True))} back to NULL"
        )
        recreated.update(delete_date=None)
    if errors:
        raise CommandError("Not all tables could be created")


def create_legacy_tables(
    command: BaseCommand,
    datasets: Iterable[Dataset],
    allow_unmanaged: bool = False,
    base_app_name: str | None = None,
    skip: list[str] | None = None,
) -> None:  # noqa: C901
    errors = 0
    command.stdout.write("Creating tables")

    # First create all models. This allows Django to resolve  model relations.
    models = []
    to_be_skipped = set(skip if skip is not None else [])

    # Because datasets are related, we need to 'prewarm'
    # the datasets cache (the DatasetSchema.loader)
    # by accessing the `Dataset.schema` attribute.
    for dataset in datasets:
        dataset.schema  # noqa: B018

    for dataset in datasets:
        if not dataset.enable_db or dataset.name in to_be_skipped:
            continue  # in case create_tables() is called by import_schemas

        factory = DjangoModelFactory(dataset)
        models.extend(factory.build_models())

    # Grouping multiple versions of same model by table name
    models_by_table = defaultdict(list)
    for model in models:
        models_by_table[model._meta.db_table].append(model)

    # Track which tables have been deleted before
    all_created_tables = set()

    # Create all tables
    with connection.schema_editor() as schema_editor:
        for db_table_name, models_group in models_by_table.items():
            # Only create tables if migration is allowed
            # - router allows it (not some external database)
            # - table is not a view
            # - model is managed (not by default)
            # - user overrides this (e.g. developer)
            # - create table for latest version of this dataset group
            model = max(models_group, key=lambda model: model._table_schema.version)

            is_view = False

            for view_table in model._dataset.schema.tables:
                if db_table_name == view_table.id and view_table.is_view:
                    command.stdout.write(f"  Skipping view: {db_table_name}")
                    is_view = True

            if is_view:
                continue

            router_allows = router.allow_migrate_model(model._meta.app_label, model)
            if not router_allows:
                command.stdout.write(f"  Skipping externally managed table: {db_table_name}")
                continue

            if not allow_unmanaged and not model._meta.can_migrate(connection):
                command.stderr.write(f"  Skipping non-managed model: {model._meta.db_table}")
                continue

            try:
                with transaction.atomic():
                    schema_editor.create_model(model)
            except (DatabaseError, ValueError) as e:
                command.stderr.write(f"  Cannot create table {model._meta.db_table}: {e}")
                if not re.search(r'relation "[^"]+" already exists', str(e)):
                    errors += 1
            else:
                command.stdout.write(f"* Created table {model._meta.db_table}")
                created_table = DatasetTable.objects.filter(db_table=model._meta.db_table).first()
                if created_table:
                    all_created_tables.add(created_table.db_table)

    # Set delete_date to null for recreated tables
    recreated_qs = DatasetTable.objects.filter(
        db_table__in=all_created_tables, delete_date__isnull=False
    )
    if recreated_qs:
        command.stdout.write(
            f"* Setting delete date for recreated tables "
            f"{', '.join(table.db_table for table in recreated_qs)} back to NULL"
        )
        recreated_qs.update(delete_date=None)

    if errors:
        raise CommandError("Not all tables could be created")
