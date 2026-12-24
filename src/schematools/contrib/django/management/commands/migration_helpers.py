from __future__ import annotations

import re

from django.apps import apps
from django.core.management import BaseCommand
from django.db import DEFAULT_DB_ALIAS, connections
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.migrations import Migration
from django.db.migrations.autodetector import MigrationAutodetector
from django.db.migrations.graph import MigrationGraph
from django.db.migrations.questioner import InteractiveMigrationQuestioner
from django.db.migrations.state import ModelState, ProjectState

from schematools.contrib.django.factories import DjangoModelFactory
from schematools.contrib.django.models import Dataset
from schematools.contrib.django.projections import GraphModelFactory
from schematools.db.layout import Layout
from schematools.db.migration_planning import TableChange, TablePlan
from schematools.exceptions import DatasetTableNotFound
from schematools.types import DatasetTableSchema


def execute_table_changes(command: BaseCommand, plan: TablePlan) -> None:
    """Run the already-checked migration/reset plan so conflicts are caught before writes."""
    for change in plan.changes:
        for reason in change.reasons:
            command.stdout.write(f"  {reason}")
        if change.action == "skip":
            continue
        if plan.previous is None:
            raise ValueError(f"No previous layout for {change.origins!r}.")
        if change.action == "reset":
            parent = next(
                (
                    plan.previous.table(*binding)
                    for binding in change.before
                    if plan.previous.origin(*binding).purpose == "authored"
                ),
                None,
            )
            if parent is None:
                raise ValueError(f"Reset has no authored table for {change.origins!r}.")
            for binding in change.before:
                physical = plan.previous.table(*binding)
                if physical is not parent:
                    _drop_projection(physical.schema, physical.name)
            _drop_projection(parent.schema, parent.name)
            command.stdout.write(
                f"Dropped table {parent.name} due to breaking changes while under development."
            )
        else:
            migrate_projection(command, plan.previous, plan.incoming, change)


def _drop_projection(schema: str, name: str) -> None:
    connection = connections[DEFAULT_DB_ALIAS]
    quote = connection.ops.quote_name
    with connection.schema_editor() as editor:
        editor.execute(f"DROP TABLE IF EXISTS {quote(schema)}.{quote(name)};")


def migrate_projection(
    command: BaseCommand,
    previous: Layout,
    incoming: Layout,
    change: TableChange,
) -> None:
    """Let Django run the chosen migration so its existing SQL behavior is preserved."""
    dataset_id, version, table_id = change.before[0]
    app_label = f"{dataset_id}_{version}"
    command.stdout.write(f"* Processing table {table_id}")
    base = ProjectState()
    before_factory = GraphModelFactory(previous)
    after_factory = GraphModelFactory(incoming)
    excluded = set(change.before)
    for projection in previous.version(dataset_id, version):
        binding = (dataset_id, version, projection)
        if binding not in excluded:
            model = before_factory.build_model(binding, managed=True, use_fk_fields=False)
            base.add_model(PatchedModelState.from_model(model, exclude_rels=True))

    def state(
        bindings: tuple[tuple[str, str, str], ...], factory: GraphModelFactory
    ) -> ProjectState:
        """Build model states from the graph so Django can compare old and new table shapes."""
        result = base.clone()
        for binding in bindings:
            model = factory.build_model(
                binding, managed=True, use_fk_fields=False, app_label=app_label
            )
            result.add_model(PatchedModelState.from_model(model, exclude_rels=True))
        return result

    current = state(change.before, before_factory)
    updated = state(change.after, after_factory)
    for layout in (previous, incoming):
        for dataset_version in layout.dataset(dataset_id).versions:
            label = f"{dataset_id}_{dataset_version.id}"
            apps.all_models.pop(label, None)
            apps.app_configs.pop(label, None)
    apps.clear_cache()
    if getattr(command, "verbosity", 1) >= 2:
        command.stdout.write(f"Current state for {dataset_id}")
        command.stdout.write(str({key: value.fields for key, value in current.models.items()}))
        command.stdout.write(f"Updated state for {dataset_id}")
        command.stdout.write(str({key: value.fields for key, value in updated.models.items()}))
    migrations = get_migrations(current, updated, apps={app_label}, migration_name=app_label)
    if not migrations:
        command.stdout.write(f"  No changes detected for table {table_id}")
    for app_migrations in migrations.values():
        for migration in app_migrations:
            current = execute_migration(command, connections[DEFAULT_DB_ALIAS], current, migration)


def migrate(
    command: BaseCommand,
    current_dataset: Dataset,
    updated_dataset: Dataset,
    current_table: DatasetTableSchema,
    updated_table: DatasetTableSchema,
    real_apps: list[str],
    version: str | None = None,
    database: str = DEFAULT_DB_ALIAS,
    project_state: ProjectState | None = None,
):
    """
    Creates a project state for both the current dataset and the updated dataset.
    """
    # Generate a full project state that incorporates the table versions
    # The used Django migration-API calls were inspired by reading
    # the 'manage.py makemigrations' and 'manage.py sqlmigrate' command changes.
    command.stdout.write(f"* Processing table {updated_table.id}")
    base_state = get_base_project_state(command, current_dataset, current_table.id, real_apps)
    current_state = project_state or get_versioned_project_state(
        base_state, current_dataset, current_table
    )
    updated_state = get_versioned_project_state(base_state, updated_dataset, updated_table)

    # Clear any models from the app cache to avoid confusion
    for vmajor in current_dataset.schema.versions:
        app_label = f"{current_dataset.schema.id}_{vmajor}"
        if app_label in apps.all_models:
            del apps.all_models[app_label]
        if app_label in apps.app_configs:
            del apps.app_configs[app_label]
    apps.clear_cache()

    start_state = current_state

    if command.verbosity >= 2:
        command.stdout.write(f"Current state for {current_dataset.name}")
        command.stdout.write(str({k: v.fields for k, v in current_state.models.items()}))
        command.stdout.write(f"Updated state for {updated_dataset.name}")
        command.stdout.write(str({k: v.fields for k, v in updated_state.models.items()}))

    # Let the migration engine perform its magic, similar to `manage.py makemigrations`:
    name = f"{current_dataset.schema.id}_{version or current_dataset.schema.default_version}"
    migrations = get_migrations(
        current_state,
        updated_state,
        apps={name},
        migration_name=name,
    )
    if not migrations:
        command.stdout.write(f"  No changes detected for table {current_table.id}")
        return start_state

    # Generate SQL per migration file, just like `manage.py sqlmigrate` does:
    connection = connections[database]
    for _app, app_migrations in migrations.items():
        for migration in app_migrations:
            start_state = execute_migration(command, connection, start_state, migration)
    return start_state


def drop_table(table_id):
    """Drop a database table."""
    connection = connections[DEFAULT_DB_ALIAS]
    with connection.schema_editor() as schema_editor:
        schema_editor.execute(f"DROP TABLE IF EXISTS {table_id};")


def get_base_project_state(
    command: BaseCommand, dataset_model: Dataset, exclude_table: str, real_apps: list[str]
) -> ProjectState:
    """Generate the common/shared project state.

    This includes all other models of the dataset, as those may be referenced by relations.
    It excludes the versioned table, since that will differ.
    """
    if command.verbosity >= 2:
        command.stdout.write(f"-- Building shared state for {dataset_model.name}")

    project_state = ProjectState(real_apps=set(real_apps))

    # Generate model states for all other tables in the dataset
    for vmajor, version in dataset_model.schema.versions.items():
        for table in version.get_tables(include_nested=True, include_through=True):
            # Exclude the actual table that changes, including any nested/through tables.
            if table.id == exclude_table or (
                table.has_parent_table and table.parent_table.id == exclude_table
            ):
                continue

            project_state.add_model(get_model_state(dataset_model, table, vmajor=vmajor))

    return project_state


def get_versioned_project_state(
    base_state: ProjectState, dataset_model: Dataset, table: DatasetTableSchema
) -> ProjectState:
    """Generate the final project state.
    This clones the base state, so other related models are only created once.
    """
    project_state = base_state.clone()
    for vmajor, version in dataset_model.schema.versions.items():
        try:
            version.get_table_by_id(table.id)
            project_state.add_model(get_model_state(dataset_model, table, vmajor=vmajor))

            # Add any nested tables and through tables,
            # that are also part of this table schema.
            for field in table.fields:
                if (through_table := field.through_table) is not None:
                    project_state.add_model(
                        get_model_state(dataset_model, through_table, vmajor=vmajor)
                    )
                elif (nested_table := field.nested_table) is not None:
                    project_state.add_model(
                        get_model_state(dataset_model, nested_table, vmajor=vmajor)
                    )
        except DatasetTableNotFound:
            # This table is not part of the dataset version, so we ignore it.
            continue

    return project_state


def get_model_state(
    dataset_model: Dataset, table: DatasetTableSchema, managed=True, vmajor=None
) -> ModelState:
    """Generate the model state for a table."""
    # The migration-engine will only consider models that have "managed=True".
    # This is turned off by default for the DjangoModelFactory.build_model() logic,
    # and needs to be overwritten here (patching model._meta and its original_attrs is nasty).
    factory = DjangoModelFactory(dataset_model)
    if vmajor is not None:
        factory.set_version(vmajor)

    model_class = factory.build_model(
        table,
        meta_options={"managed": managed},
        use_fk_fields=False,
    )

    # Keep exclude_rels=True to avoid pulling M2M relations into the migration state.
    return PatchedModelState.from_model(model_class, exclude_rels=True)


def get_migrations(
    state1: ProjectState, state2: ProjectState, apps: set[str], migration_name: str
) -> dict[str, list[Migration]]:
    """Generate a migration object for the given table versions."""
    detector = MigrationAutodetector(
        from_state=state1,
        to_state=state2,
        questioner=InteractiveMigrationQuestioner(specified_apps=apps),
    )
    # The dependency graph remains empty here, as we assume all other models are still
    # in place. We only compare the changes between 2 models of the same table.
    dependency_graph = MigrationGraph()
    return detector.changes(
        dependency_graph,
        trim_to_apps=apps,
        migration_name=migration_name,
    )


def execute_migration(
    command: BaseCommand,
    connection: BaseDatabaseWrapper,
    start_state: ProjectState,
    migration: Migration,
) -> ProjectState:
    """Print the SQL statements for a migration"""
    with connection.schema_editor(collect_sql=True, atomic=migration.atomic) as schema_editor:
        command.stdout.write(f"-- Migration {migration.name} for dataset {migration.app_label}")
        try:
            start_state = migration.apply(start_state, schema_editor, collect_sql=True)
        except Exception:
            # On crashes, still show the generated statements so far
            command.stdout.write("\n".join(schema_editor.collected_sql))
            raise

        # Filter out ALTER COLUMN statements
        collected_sql = _filter_alter_type_statements(schema_editor.collected_sql)
        # Escape % signs
        collected_sql = _escape_percentage_chars(collected_sql)
        # Remove already executed sql statements

        # If we've only got comments left, skip this migration
        if all(statement.startswith("--") for statement in collected_sql):
            command.stdout.write("-- No actual SQL statements generated, skipping this migration")
            return start_state

        schema_editor.collect_sql = False
        if command.verbosity >= 2:
            command.stdout.write("Collected SQL")
            command.stdout.write("\n".join(collected_sql))
        schema_editor.execute("\n".join(collected_sql))
    return start_state


def _filter_alter_type_statements(sql: list) -> list:
    """Filter ALTER TYPE statements from the generated SQL since this causes issues
    with our views. This function can be removed once we either:
        - Drop our views before running the ALTER TYPE statements and recreate them
        - Patch the migration logic in Django to not create an ALTER TYPE statement when
          adding or changing a db_comment
    """
    return [s for s in sql if not re.search(r"ALTER COLUMN.+TYPE", s)]


def _escape_percentage_chars(sql: list) -> list:
    """Escape percent signs in comments and constraints from the generated SQL since this causes
    issues when executing this on the database.
    """
    return [
        s.replace("%", "%%") if re.search(r"COMMENT.+", s) or re.search(r"CONSTRAINT.+", s) else s
        for s in sql
    ]


class PatchedModelState(ModelState):
    """A workaround to avoid breaking migration rendering."""

    def clone(self):
        """Return an exact copy of this ModelState."""
        # Workaround for Django issue. The fields get bound to a model during the first
        # migration operation, which breaks reusing them in migrations.
        # Quick fix is to deep-clone the fields too:
        self.fields = {name: field.clone() for name, field in self.fields.items()}
        return super().clone()
