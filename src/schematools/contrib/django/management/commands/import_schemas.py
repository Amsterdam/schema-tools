from __future__ import annotations

from collections import deque
from collections.abc import Iterable
from pathlib import Path

from django.conf import settings
from django.core.management import BaseCommand, call_command
from django.db import transaction

from schematools import validation
from schematools.contrib.django.factories import DjangoModelFactory
from schematools.contrib.django.management.commands.migration_helpers import (
    drop_table,
    migrate,
)
from schematools.contrib.django.metadata import import_metadata
from schematools.contrib.django.models import Dataset
from schematools.exceptions import DatasetTableNotFound
from schematools.loaders import FileSystemSchemaLoader, get_schema_loader
from schematools.types import DatasetSchema, DatasetTableSchema

from .create_tables import create_tables
from .create_views import create_views


class Command(BaseCommand):
    help = """Import Amsterdam schema files.

    import_schemas imports all schemas from $SCHEMA_URL,
    unless schema files/URLs are given as positional arguments.
    """
    requires_system_checks = []

    def add_arguments(self, parser):
        parser.add_argument("schema", nargs="*", help="Local schema files to import")
        parser.add_argument(
            "--schema-url",
            default=settings.SCHEMA_URL,
            help=f"Schema URL (default: {settings.SCHEMA_URL})",
        )
        parser.add_argument("--create-tables", dest="create_tables", action="store_true")
        parser.add_argument("--create-views", dest="create_views", action="store_true")
        parser.add_argument("--no-create-tables", dest="create_tables", action="store_false")
        parser.add_argument("--migrate-tables", dest="migrate_tables", action="store_true")
        parser.add_argument("--no-migrate-tables", dest="migrate_tables", action="store_false")
        parser.add_argument(
            "--table-id",
            dest="table_id",
            help="Only import the specified table, used for testing",
        )
        parser.set_defaults(create_tables=False)
        parser.set_defaults(create_views=False)
        parser.set_defaults(migrate_tables=True)

    def handle(self, *args, **options):
        self.verbosity = options["verbosity"]
        if not any(options[flag] for flag in ("migrate_tables", "create_tables", "create_views")):
            import_metadata(self, options)
            return
        self.schema_dependencies = deque()
        all_datasets = Dataset.objects.all()
        current_datasets = {Dataset.name_from_schema(ds.schema): ds for ds in all_datasets}

        if options["schema"]:
            schemas = self.get_schemas_from_files(options["schema"])
        else:
            schemas = self.get_schemas_from_url(options["schema_url"])

        with transaction.atomic():
            if schemas and current_datasets:
                # Check if there are datasets missing
                missing_datasets = self.get_missing_datasets(current_datasets, schemas)

                missing_set = set(missing_datasets)
                datasets_to_restore = [
                    ds
                    for ds in all_datasets
                    if ds not in missing_set and ds.delete_date is not None
                ]

                if datasets_to_restore:
                    with transaction.atomic():
                        Dataset.objects.filter(name__in=datasets_to_restore).update(
                            delete_date=None
                        )
                        for ds in datasets_to_restore:
                            self.stdout.write(
                                f"* Setting delete date for recreated dataset "
                                f"{ds.name} back to NULL"
                            )

                if missing_datasets:
                    # If missing, delete these schemas from datasets_dataset table
                    for dataset in missing_datasets:
                        self.stdout.write(f"Missing dataset: {dataset.name}")
                        call_command("soft_delete_schemas", dataset.name)

            updated_datasets = self._run_import(schemas)
            if not updated_datasets:
                self.stdout.write("No new datasets imported")
                return

            if options["migrate_tables"]:
                self._migrate_tables(current_datasets, updated_datasets, options)

            # Reasons for not creating tables directly are to manually configure the
            # "Datasets" model flags first. E.g. disable "enable_db".
            if options["create_tables"]:
                create_tables(self, updated_datasets, allow_unmanaged=True)

            if options["create_views"]:
                create_views(self, updated_datasets)

    def get_missing_datasets(
        self, current_datasets: dict[str, Dataset], schemas: dict[str, DatasetSchema]
    ) -> list[Dataset]:
        # Check if datasets_dataset table contains datasets not present in the schemas
        current_names = set(current_datasets.keys())

        # Get snake case names for schema objects
        schema_names = {Dataset.name_from_schema(schema_obj) for schema_obj in schemas.values()}

        # Datasets in current_datasets but missing in schemas
        missing_datasets = current_names - schema_names

        return [current_datasets[key] for key in list(missing_datasets) if key in current_datasets]

    def get_schemas_from_files(self, schema_files) -> dict[str, DatasetSchema]:
        """Import all schema definitions from the given files."""
        schemas = {}
        shared_loaders = {}

        def _get_shared_loader(path):
            # Make sure all datasets that share the same root also share the same loader,
            # so relations between the separate files can be resolved.
            if (loader := shared_loaders.get(path)) is None:
                shared_loaders[path] = loader = FileSystemSchemaLoader(
                    path, loaded_callback=self._loaded_callback
                )
            return loader

        for filename in schema_files:
            self.stdout.write(f"Loading schemas from {filename}")
            file = Path(filename).resolve()
            if file.is_dir():
                # As intended, read all datasets
                # The folder might be a sub path in the repository,
                # in which case only a few datasets will be imported.
                schemas.update(_get_shared_loader(file).get_all_datasets())
            else:
                # Previous logic also allowed selecting a single file by name.
                # This still needs to resolve the root to resolve relations,
                # and to make sure the 'path' is correctly calculated.
                root = FileSystemSchemaLoader.get_root(file)
                dataset = _get_shared_loader(root).get_dataset_from_file(file)
                # Random files may not follow the folder/dataset.json convention,
                # calculate the path here instead of using loader.get_dataset_path().
                path = file.parent.relative_to(root)
                if str(path) == ".":
                    path = dataset.id  # workaround for unit tests

                schemas.update({path: dataset})
        return schemas

    def get_schemas_from_url(self, schema_url) -> dict[str, DatasetSchema]:
        """Import all schema definitions from a URL"""
        self.stdout.write(f"Loading schema from {schema_url}")
        self.loader = get_schema_loader(schema_url, loaded_callback=self._loaded_callback)
        return self.loader.get_all_datasets()

    def _loaded_callback(self, schema: DatasetSchema):
        """Track which schema's get loaded. This is also used for dependency tracking."""
        self.stdout.write(f"* Loaded {schema.id}")

        self.schema_dependencies.append(schema)

    def _load_dependencies(self, dataset_schema: DatasetSchema, dataset) -> list[str]:
        """Make sure any dependencies are loaded.

        Returns the list of "real app names", which tells Django migrations those apps
        are not part of the project state, but can be found in the main app registry itself.
        """
        related_ids = dataset_schema.related_dataset_schema_ids
        real_apps = []

        # Load first, and this fills the cache.
        for dataset_id in related_ids - {dataset_schema.id}:
            dataset_schema.loader.get_dataset(dataset_id, prefetch_related=True)

        # Turn any loaded schema into a model.
        # And when a call to DjangoModelFactory.build_model() triggers loading of more schemas,
        # these are also picked up from the deque() collection object.
        while self.schema_dependencies:
            dependency_schema = self.schema_dependencies.popleft()
            if dependency_schema.id == dataset_schema.id:
                continue

            if self.verbosity >= 2:
                self.stdout.write(f"-- Building models for {dependency_schema.id}")
            DjangoModelFactory(dataset).build_models()
            real_apps.extend(
                [f"{dependency_schema.id}_{vmajor}" for vmajor in dependency_schema.versions]
            )

        return real_apps

    def _get_table_errors(self, current_schema: dict, updated_schema: dict) -> list[str]:
        """
        Check whether the identifier and required fields have changed or any fields have
        breaking changes.
        """

        # Identifier
        previous_identifier: str | list[str] | None = current_schema.get("identifier")
        next_identifier: str | list[str] | None = updated_schema.get("identifier")
        table_errors = validation.validate_schema_identifier(previous_identifier, next_identifier)

        # Required fields
        previous_required: str | list[str] | None = current_schema.get("required")
        next_required: str | list[str] | None = updated_schema.get("required")
        table_errors.extend(
            validation.validate_schema_required_fields(previous_required, next_required)
        )

        # Other fields
        previous_fields = current_schema["properties"]
        next_fields = updated_schema["properties"]
        table_errors.extend(validation.validate_table(previous_fields, next_fields))
        return table_errors

    def _migrate_tables(
        self,
        current_datasets: dict[str, Dataset],
        updated_datasets: Iterable[Dataset],
        options,
    ):
        # Loop over updated datasets and perform migrations.
        for updated_dataset in updated_datasets:
            current_dataset = current_datasets.get(
                Dataset.name_from_schema(updated_dataset.schema)
            )
            if not current_dataset:  # New dataset
                continue

            real_apps = self._load_dependencies(updated_dataset.schema, updated_dataset)
            processed: set[tuple[str, str]] = set()
            table_filter = options.get("table_id")
            for ds_version, current_version in current_dataset.schema.versions.items():
                updated_version = updated_dataset.schema.versions.get(ds_version)
                if updated_version is None:
                    self.stdout.write(
                        f"Version {ds_version} deleted in updated dataset, skipping..."
                    )
                    continue

                for current_table in current_version.get_tables(
                    include_nested=False, include_through=False
                ):
                    if table_filter and table_filter != current_table.id:
                        continue

                    table_key = (current_table.id, current_table.version.vmajor)
                    if table_key in processed:
                        continue
                    processed.add(table_key)

                    try:
                        updated_table = updated_version.get_table_by_id(
                            current_table.id,
                            include_nested=False,
                            include_through=False,
                        )
                    except DatasetTableNotFound:
                        self.stdout.write(
                            f"Table {current_table.id} deleted in updated dataset version "
                            f"{ds_version}, skipping..."
                        )
                        continue

                    # If the table is under_development and there are breaking changes to
                    # the table, drop the table
                    if current_table.status == DatasetTableSchema.Status.under_development:
                        table_errors = self._get_table_errors(
                            current_table.json_data()["schema"],
                            updated_table.json_data()["schema"],
                        )
                        if len(table_errors) > 0:
                            for error in table_errors:
                                self.stdout.write(f"  [ERROR]: {error}")
                            if not options["create_tables"]:
                                self.stdout.write(
                                    "Not dropping table, as create_tables is set to false."
                                )
                            else:
                                # Drop the table and rely on create_tables to create it again.
                                for field in current_table.fields:
                                    if through_table := field.through_table:
                                        drop_table(through_table.db_name)
                                drop_table(current_table.db_name)
                                self.stdout.write(
                                    f"Dropped table {current_table.db_name} due to breaking "
                                    "changes while under development."
                                )
                            # Do not migrate in this case.
                            continue

                    # Migrate the table, no breaking changes
                    migrate(
                        self,
                        current_dataset,
                        updated_dataset,
                        current_table,
                        updated_table,
                        real_apps,
                        version=ds_version,
                    )

    def _run_import(self, dataset_schemas: dict[str, DatasetSchema]) -> list[Dataset]:
        datasets = []
        for id, schema in dataset_schemas.items():
            path = self.loader._get_dataset_path(id) if hasattr(self, "loader") else id
            self.stdout.write(f"* Processing {schema.id}")
            dataset = self._import(schema, path)
            if dataset is not None:
                datasets.append(dataset)

        return datasets

    def _import(self, schema: DatasetSchema, path: str) -> Dataset | None:
        """Import a single dataset schema."""
        try:
            dataset = Dataset.objects.get(name=Dataset.name_from_schema(schema))
            updated = dataset.save_for_schema(schema, path)
            if updated:
                self.stdout.write(f"  Updated {schema.id}")
                return dataset
        except Dataset.DoesNotExist:
            # Create new dataset
            dataset = Dataset.create_for_schema(schema, path)
            self.stdout.write(f"  Created {schema.id}")
            return dataset

        return None
