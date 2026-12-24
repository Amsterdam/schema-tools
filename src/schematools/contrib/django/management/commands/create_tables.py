from __future__ import annotations

import re
from collections.abc import Iterable

from django.core.management import BaseCommand, CommandError
from django.db import DatabaseError, connection, router, transaction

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
