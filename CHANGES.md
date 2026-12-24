# 2026-12-24 (10.0.0-rc5)

* Add graph-based access policies for scope, profile, field, and mandatory-filter permissions, replacing legacy authorization helpers.
* Apply database grants from canonical graphs and relational layouts, creating managed roles and revoking existing privileges before reapplying grants.
* Simplify the permissions CLI to load a schema repository folder or URL, removing legacy role, scope, profile, dry-run, and partial-application options.

# 2026-12-23 (10.0.0-rc4)

* Plan relational layouts from graph datasets, preserving canonical origins and display identifiers in database projections.
* Migrate SQLAlchemy and Django factories, mock generation, and relation population to shared layouts, with backend-specific realization in adapters.

# 2026-12-23 (9.14.11)

* Security fix

# 2026-12-22 (10.0.0-rc3)

* Complete the graph-based schema import flow with canonical catalog snapshots and planned metadata, table, migration, reset, and view operations.
* Add graph-based schema change analysis, physical table planning, Django model projections, and migration integration.
* Remove legacy schema-loading paths from schema, table, and view imports while adding regression coverage for graph-planned behavior.

# 2026-12-21 (10.0.0-rc2)

* Added pure graph comparison and breaking-change analysis.
* Added physical-table planning for migrations, resets, skips, creations, shared origins, and conflicting targets.
* Routed imports without view creation through the planned metadata → migration/reset → creation flow.
* Added graph-based Django model projections and updated standalone table creation while retaining Django migration execution behavior.
* Added regression coverage for option combinations, shared tables, conflict preflight, resets, catalog baselines, and creation behavior.

# 2026-12-14 (10.0.0-rc1)

* Introduce `GraphRepository` and a fully resolved schema graph with shared object identities and explicit cache invalidation.
* Keep graph domain objects free of I/O, legacy loaders and physical database projections.
* Add filesystem, HTTP and database repository adapters with in-memory navigation after materialization.
* Migrate metadata-only schema imports to full repository materialization, pre-write planning and atomic catalog updates.
* Persist canonical graph snapshots for datasets, publishers, scopes and profiles, preserving table versions, relations, permissions and exports.
* Refresh selected snapshots through regular imports, without legacy read fallbacks or historical data conversion.

# 2026-12-09 (9.14.10)

* Fix bug with reverse relations for Django models

* # 2026-12-08 (9.14.9)

* Fix bug in delete_date overwrite

# 2026-11-18 (9.14.8)

* Fixed relative path resolution for self.root to an absolute path

# 2026-11-10 (9.14.7)

* Treat adding fields to required_fields as a breaking change

# 2026-10-29 (9.14.6)

* Fix bug in enable_api for datasets with delete_date

# 2026-10-29 (9.14.5)

* Fix bug in mainGeometry is a relation

# 2026-10-15 (9.14.4)

* Security updates

# 2026-10-15 (9.14.3)

* Drop and recreate under-dev tables when a dataset identifier is changed.

# 2026-10-06 (9.14.2)

* Fix export scope access checks so tables and fields are filtered correctly when multiple scopes are used.

# 2026-09-24 (9.14.1)

* Fix mistake in return of `table_schema.has_relation_as_main_geometry`

# 2026-09-22 (9.14.0)

* Allow mainGeometry to be relation to another table

# 2026-09-09 (9.13.0)

* Add discontinued version and table status with validation.

# 2026-08-18 (9.12.7)

* Bump some dependencies.

# 2026-08-13 (9.12.6)

* Bugfix scope of export should be in set of auth scopes (this failed in case of multiple auth scopes)

# 2026-08-12 (9.12.5)

* Accept array-shaped temporal relations by validating the item object properties, and add regression coverage.
* Validate across all tables in a dataset instead of only the default version's tables.
* Prevent use of DatasetSchema.tables in validators so we don't make the same mistake again.

# 2026-08-04 (9.12.4)

* Parse valid Databricks relations when ingesting Unity Catalog metadata.
* Handle Databricks array and object columns, including nested field definitions that have
  path-like tags, i.e.: `schema:items:properties:field_name:type = "string".

# 2026-07-30 (9.12.3)

* Improve Databricks schema generation by setting identifier and display from the first field and inferring `mainGeometry` from the first geo field.
* Represent Databricks date, time, and timestamp columns as strings with the matching schema formats.
* Preserve unicode characters in json files.
* Only write to dataset.json when necessary.

# 2026-07-30 (9.12.2)

* Bufix table filter on dataset instead of name for expired schemas.

# 2026-07-29 (9.12.1)

* Allow the CLI to load without the optional Databricks dependencies; only the `ingest` command now requires that extra when used.
* Report validator exceptions as validation errors instead of aborting validation.
* Improve test database and SQLite cleanup, and add coverage for import, export, CLI, and permission flows.

# 2026-07-29 (9.12.0)

* Refactor Databricks Unity Catalog types and client handling.
* Fix escaping of `%` in Django migration helper constraint statements.

# 2026-07-23 (9.12.0-rc4)

* Get metadata from system.information_schema as SELECT is not possible for other tables.

# 2026-07-22 (9.12.0-rc3)

* Instead use raw sql to get table description.
* Fix: put files in correct directory when calling `ingest` from other directory.
* Fix: cast databricks type to schema type.

# 2026-07-21 (9.12.0-rc2)

* Use include_browse to fetch tables.

# 2026-07-08 (9.12.0-rc1)

* Create schema files based on Unity Catalog tables.

# 2026-06-24 (9.11.0)

* Added soft and hard delete functionalities to delete tables after grace period.

# 2026-06-22 (9.10.2)

* Bugfix: output the leaf nodes of the ErrorTree rather than the root in case of anyOf/oneOf
  validation.

# 2026-06-22 (9.10.1)

* Bugfix: output all validation errors, not just the best match.
* Bugfix: remove temporary token from error logging.
* Adjust markdown output for better readability.

# 2026-06-15 (9.10.0)

* Output validation errors as markdown todos from CLI commands.

# 2026-06-15 (9.9.0)

* Upgrade toolchain to use `uv`.
  * Pin all dependencies
  * Clean up docker setup
  * Update Makefile
  * Update github workflows
  * Update README.md
  * Add dependabot

# 2026-06-15 (9.8.3)

* Bugfix for geopackage exports where the sole table of an export had the same id as the name of the
  export.

# 2026-05-28 (9.8.2)

* Rollback from validate datasets for relations to temporal tables.

# 2026-05-28 (9.8.1)

* Fix bug for relations to temporal tables.

# 2026-05-22 (9.8.0)

* Add retry logic and failure capture to exports. Failures now do not result in the end of the
  whole export flow, just that specific export. Subsequent exports are executed. The export
  function returns a list of ExportTableFailures.

# 2026-05-19 (9.7.0)

* Added handling for array fields in csv exports.

# 2026-05-04 (9.6.4)

* Fix bug in migration logic for adding relations to other datasets.

# 2026-05-04 (9.6.3)

* Fix bug in migration logic for adding relations.
* Fix bug in migration logic for adding field on table present in multiple versions.

# 2026-05-04 (9.6.2)

* Fix bug in migration logic when table with same name exists in multiple versions.

# 2026-05-04 (9.6.1)

* Fix bug in migration logic when default version is changed.
* Fix deprecation warning about jsonschema format checker.
* Mute RuntimeWarnings in tests.

# 2026-04-28 (9.6.0)

* Remove dry-run/execute flag from import schemas command as this is unused.
* Remove export_enabled column, as exports are now defined in the schema.

# 2026-04-23 (9.5.0)

* Refactor exports so that it does not reuse the same db connection for all exports. Instead pass
  in the db engine and create a connection for each export.

# 2026-04-22 (9.4.3)

* Bugfix: Do not migrate any table that doesn't change its version.

# 2026-04-09 (9.4.2)

* Add validation for fields with a relation: these should NOT end with "Id".

# 2026-04-08 (9.4.1)

* Add deprecated state to DatasetVersion Django model.

# 2026-04-08 (9.4.0)

* Merge Geopackage exports into one file with multiple layers if multiple tables are selected.
* Bugfix: correct the export of subfields (which have their own db column).

# 2026-04-08 (9.4.0-rc4)

* Bugfix: correct the exporting of subfields for jsonlines.

# 2026-04-07 (9.4.0-rc3)

* Bugfix: correct the exporting of subfields (which have their own db column).

# 2026-04-07 (9.4.0-rc2)

* Bugfix: set correct output_path in merge logic.

# 2026-04-02 (9.4.0-rc1)

* Merge geopackage exports into one file with multiple layers.

# 2026-03-31 (9.3.1)

* Add extra validation for export scopes, ensuring the tables in an export have at least one field with the given scope.

# 2026-03-30 (9.3.0)

* Add enableGeoSearch flag to be able to configure the geosearch functionality in the schema.

# 2026-03-26 (9.2.4)

* Bugfix: exports can now refer to a non-default version, the code now reflects that.
* Order exports such that uploads are done as soon as possible.

# 2026-03-25 (9.2.3)

* Bugfix: Compare scopes with scopes, not strings with scopes.
* Added __str__ method to Export for better logging.

# 2026-03-24 (9.2.2)

* Bugfix: Ensure metadata only contains string values.

# 2026-03-24 (9.2.1)

* Bugfix: Ensure exports end up in the right folder in the storage container.

# 2026-03-23 (9.2.0)

* Refactor exports, so that it uses the export definitions from the schema.

# 2026-03-09 (9.1.16)

* Add validation that publisher in publisher field and scopes in auth fields exist.

# 2026-03-09 (9.1.15)

* Add validation and types for export definitions available in metaschema 4.1.0.

# 2026-03-09 (9.1.14)

* Bugfix: Migrate non-breaking changes of tables that are not in default version.

# 2026-03-09 (9.1.13)

* Fix issue with schema version validation when fields are added and metadata is changed at the same time.

# 2026-02-19 (9.1.12)

* Set correct user and permission for creating views and cronjobs.

# 2026-02-10 (9.1.11)

* Fix bug in create views so that now multiple sql statements can be executed.

# 2026-02-04 (9.1.10)

* Add github workflow for publishing the package.

# 2026-01-29 (9.1.9)

* Fix missing imports by removing unused code.

# 2026-01-27 (9.1.8)

* Bugfix for geopackage export with psycopg3

# 2026-01-27 (9.1.7)

* Add validation for changing the identifier of a table schema

# 2026-01-14 (9.1.6)

* Allow under_development tables in stable datasets

# 2026-01-12 (9.1.5)

* Support Python 3.14

# 2026-01-08 (9.1.4)

* Fix escaping of % signs in field comments on create tables.

# 2026-01-06 (9.1.3)

* Fix Django deprecation warnings.
* Remove pre-Django4.2 UnlimitedCharField.

# 2026-01-06 (9.1.2)

* Fix issue with dataset version validation.

# 2025-12-30 (9.1.1)

* Fix issue with table validation.

# 2025-12-28 (9.1.0)

* Added DatasetSchema classmethod to filter on tables.

# 2025-12-23 (9.0.2)

* Refactor towards updated structure for subresources.

# 2025-12-19 (9.0.1)

* Restore support for Django 4.2, which was accidentally dropped.

# 2025-11-27 (9.0.0)

* Ensure schematools can handle metaschema v4:
  * Rename lifecycleStatus to status dataset versions, and add a new option `superseded`.
  * Add enableAPI flag to replace status `beschikbaar/niet_beschikbaar`
  * Remove temporary statusses from rc1
* Add extra validation for major version bumps in tables
* Add subresources property to tables

# 2025-11-27 (9.0.0-rc1)

* Temporary allow `beschikbaar` and `niet_beschikbaar` to be able to migrate datasets for metaschema v4

# 2025-11-26 (8.7.2)

* Fix small issue with dataset validation when a minor version bump should happen.

# 2025-11-17 (8.7.1)

* Revert automatically setting grants on columns targeted by rowLevelAuth. Instead, validate that
  users set the correct auth in the schema.

# 2025-11-12 (8.7.0)

* Add RowLevelAuthorisation type and `rla` attribute to the DatasetTableSchema. This can be read out
  in other applications to enforce row level authorisation
* Ensure that during `permissions apply` the targets of a rowLevelAuth definition get a grant linked
  to the availability of the feature. This can be used to ensure older versions cannot circumvent
  this authorisation.

# 2025-11-11 (8.6.0)

* Add validation for rowLevelAuth if it exists on the table. Ensure source and target
  fields exist and source field is a boolean.

# 2025-10-14 (8.5.1)

* Revert not creating tables for datasets which are unavailable.

# 2025-10-14 (8.5.0)

* Validate the version numbers of tables and dataset versions so that they adhere to Semantic
  Versioning.

# 2025-10-06 (8.4.2)

* Add method to retrieve all Scope objects from database storage to DatabaseSchemaLoader

# 2025-09-30 (8.4.1)

* Add `url_safe_id` property to SchemaType

# 2025-09-30 (8.4.0)

* Delete datasets when dataset.json schema is deleted.
* Added management commands to import scopes and publishers.

# 2025-09-25 (8.3.6.post1)

* Minor fix for error in scope filtering

# 2025-09-24 (8.3.6)

* DatasetSchema method to filter table fields based on scope

# 2025-09-17 (8.3.5)

* Use unversioned filenames for exports (previously only '_v1' was removed).

# 2025-09-10 (8.3.4)

* Add migrate tables flag to import schemas.

# 2025-09-10 (8.3.3)

* Validate that the default version is enabled instead of the only enabled version.

# 2025-09-09 (8.3.2)

* Only create dynamic models for available dataset versions

# 2025-08-28 (8.3.1)

* Bugfix: permissions are applied to all tables, not just those in the default version.

# 2025-08-28 (8.3.0)

* Validation for shortnames and abbreviated field names

# 2025-08-19 (8.2.3)

* Escape percent sign in database comments

# 2025-07-02 (8.2.2)

* We now handle profiles a little bit different, as the structure of the index file has been
  nested by team.

# 2025-06-30 (8.2.1)

* Bugfix: URLProfileLoader called a possibly non-existent callback. Added check.

# 2025-06-26 (8.2.0)

* Drop and replace experimental tables in import if and only if they contain breaking changes
* Fixed argument type bug which resulted in wrong scopes in db.

# 2025-06-25 (8.1.2)

* Bugfix: Ensure .filtered roles are available for all scopes.

# 2025-06-18 (8.1.1)

* Bugfix: fix path for nested datasets.

# 2025-06-17 (8.1.0)

* Add validation for stable datasets. Only new tables can be added to a stable dataset,
  removing or changing a table will result in an error.

# 2025-06-17 (8.0.0)

This new major release incorporates a few significant changes:

* Versioned datasets
  * Each dataset can have multiple versions available at the same time, along with
    their relations. Relations outside of their own dataset will resolve to the default
    version of the target database.
  * Refactor of the CachedSchemaLoader and the consolidation of the model factory into
    a class that can stay version-aware.
  * Note: this is not backwards compatible, as it introduces some changes in the
    structure of the database.
* Upgrade psycopg2 to psycopg3
* Mandatory Filtersets which help to be more fine-grained in authentication, ensuring
  users cannot get a whole dataset, but must fill in some fields. Data on a need-to-know
  basis is thereby better protected.

# 2025-06-12 (8.0.0-rc7)

* Bugfix in the import schemas flow, where we tried to clear cache that didn't exist, causing
  errors.

# 2025-06-11 (8.0.0-rc6)

* Change DjangoModelFactory class so that the dataset version is part of the app_label.
* Remove dependency on old model_factory and schema_models_factory

# 2025-06-05 (8.0.0-rc5)

* Create a DjangoModelFactory class that keeps track of the version, so relations are resolved
  correctly for each version.

# 2025-05-28 (8.0.0-rc4)

* Inline all tables in a migration, so that when DSO starts up, the versioned
  datasets have all necessary data in the database.

# 2025-05-08 (8.0.0-rc3)

* Make import schemas atomic and fix empty migrations.

# 2025-05-21 (8.0.0-rc2)

* Add _dataset_version attribute to models generated by factory, which is used to ensure all tables
  are findable for each version without creating duplicates.

# 2025-05-13 (8.0.0-rc1)

* Ensure schematools can handle metaschema v3:
  * Create DB entries for the versions of a dataset on their own model, link tables.
  * Save the table schemas of all versions on a dataset.
  * Update tests so they conform to the metaschema v3 structure.
* Refactor the loader so that CachedSchemaLoader is extended rather than added as
  attribute on other loaders.

# 2025-05-08 (7.7.2)

* Add flag to schema_models_factory to create all tables. This way we can use it in create_tables, but
  not break the DSO-API.

# 2025-05-08 (7.7.1)

* Fix datasets path in validate schemas

# 2025-05-08 (7.7.0)

* Create tables for all versions of a dataset.

# 2025-05-08 (7.6.4)

* Remove ALTER COLUMN statements from generated migrations, to prevent issues with our views.

# 2025-04-30 (7.6.3)

* Ensure all roles are created, not just the ones that have grants associated with them.

# 2025-04-29 (7.6.2)

* Confirm version before migrating in import_schemas.

# 2025-04-28 (7.6.1)

* Made dry run flag true by default in import schemas. Added --execute flag
  to make execution explicit.

# 2025-04-28 (7.6.0)

* Optimized export functions for memory usage.

# 2025-04-24 (7.5.6)

* Ignore some errors in batch_validate due to existing db structure.

# 2025-04-24 (7.5.5)

* Fixed connection string issue in geopackage exporter

# 2025-04-24 (7.5.4)

* Increased performance of batch-validate cli command by instantiating the validators
  only once. This is especially noticeable when many files are validated.

# 2025-04-24 (7.5.3)

* Fixed bug in geopackage exporter where coinnection objects was handled incorrectly

# 2025-04-23 (7.5.2)

* Ignore the table's `schema` property in table validation. This is a property that is not
  persisted and therefore cannot introduce breaking changes.

# 2025-04-23 (7.5.1)

* Fixed bug in geojson exporter where decimals were not exported correctly.

# 2025-04-23 (7.5.0)

* Update the import_schemas command so that it also patches the database, as we have added
  CI-steps that ensure that no breaking changes are introduced before merging to main. A
  --dry-run flag has been added as well, so that you can inspect the SQL that would be
  executed before executing it.

# 2025-04-15 (7.4.0)

* Added support to export datasets to GeoJSON

# 2025-04-08 (7.3.0)

* Add min_zoom and max_zoom properties to the DatasetTableSchema.
  This is used to determine when to show which fields in the MVT view.

# 2025-04-07 (7.2.2)

* Fix bug in read_json_path.

# 2025-04-03 (7.2.1)

* Add validate-table command to CLI. This will be used in the amsterdam-schema repo to check
  if breaking changes are introduced on the current branch.

# 2025-04-03 (7.2.0)

* Add lifecycleStatus to DatasetVersionSchema en DatasetTableSchema.

# 2025-03-31 (7.1.2)

* Removed the version name from Django model names to prevent issues in DSO-API. We will need
  this when we'll implement versioning in the DSO-API, but for now it causes issues.

# 2025-03-27 (7.1.1)

* Removed the .json extension from index files, as this has been changed in amsterdam-schema

# 2025-03-26 (7.1.0)

* Add support for versioned tables. All tables will now receive a major version number in
  their name.

# 2025-03-06 (7.0.0)

* Add support for Amsterdam Schema V3. Introduction of the DatasetVersionSchema to allow
  for multiple versions of a dataset.

# 2025-03-27 (6.5.4)

* Removed the .json extension from index files, as this has been changed in amsterdam-schema

# 2025-02-25 (6.5.2)

* Fixed bug where grantees were not found for Scope objects. This was handled by a fallback
  in previous versions.

# 2025-02-17 (6.5.1)

* Bugfix for interoperability with DSO-API. The RuntimeErrors resulting from missing loaders
  or missing scopes in the DSO test suite should be resolved this way.

# 2025-02-17 (6.5)

* Scope objects are now inlined for persistence.

# 2025-02-12 (6.4)

* The scope objects are now rearranged and contain an `accessPackages` field which in turn have
  packages for each relevant environment. `productionPackage` and `nonProductionPackage`
  properties are added as well, but these are not required in the schema.

# 2025-02-06 (6.3)

* The get_all_dataset_scopes function now prefers Scopes (with a fallback on old-school auth
  strings). These are used to create the grants.

# 2025-02-05 (6.2.2)

* Scope objects have fields for productiePackage en nonProductiePackage.

# 2025-01-31 (6.2.1)

* Auth fields can now accomodate references to separately defined scope
  objects.

# 2025-01-29 (6.2)

* Added a `validate_scopes` command to use in the Amsterdam Schema
  pre-commit.

# 2025-01-29 (6.1.4)

* Added `enable_export` column to the `datasetTable` model to be able
  to configure the exports per table.

# 2025-01-16 (6.1.3)

* Fixed `create_mock_data` to accept valid Amsterdam Schema
* Updated the arguments for the `create_mock_data`, `relate_mock_data` and `truncate_tables` to accept the
  DATASETS_LIST and DATASETS_EXCLUDE env vars.

# 2024-10-12 (6.1.2)

* Added pool_pre_ping=True to fix connection pool issues.

# 2024-10-01 (6.1.1)

* Fixed crash in `schema permissions apply` for tables that don't have a sequence in the database.

# 2024-10-01 (6.1)

* Added SQL SEQUENCE permissions in `schema permissions apply` to make `pg_dump` access easier.
* Added `has_field_filter_access()` and `filter_auth` (`filterAuth` in schema) to add permissions for list filtering.
* Added `DatasetFieldSchema.is_relation` for convenience.
* Fixed `schema permissions apply` to set the correct database grants for nested/through tables (only affects `brk.kadastraleobjecten.soortCultuurBebouwd` for now).
* Fixed accessing `DatasetFieldSchema.unit` if the unit is missing.
* Fixed typo in unused property `discription_with_unit` -> `description_with_unit`.
* Fixed clearing cached properties when `auth` or `filterAuth` are updated.

# 2024-07-15 (6.0.1)

* Fix Django<4.2 pinning.

# 2024-07-11 (6.0)

* Improved performance of auth checks (especially `has_field_access()`).
* Changed method signature of `UserScopes.has_all_scopes()` and `UserScopes.has_any_scopes()`
  (most callers should use `has_field_access()` anyway.)
* Block `deepcopy()` of schema fields, as it's very slow.
* Removed `DatasetType` base class.
* Removed `schema import events` code, as its no longer used.
* Removed deprecated API's (`schematools.utils` and `is_relation_temporal`).
* Removed wirerope dependency.
* Removed Python 3.8 style annotations.

# 2024-03-04 (5.27.0)

* Add `unit` and `description_with_unit` properties to fields.

# 2024-03-04 (5.26.1)

* Change `id_field` to snake_case. It is directly used in sql queries.

# 2024-02-29 (5.26.0)

* Added extra `id_field` to Datasettable. Needs to be configurable for geosearch.

# 2024-01-07 (5.25.0)

* Added temporal indexes

# 2024-01-06 (5.24.1)

* Fix bug in exporter where a loop through dataset tables was prematurely
  left when a tables has not export data.

# 2024-01-06 (5.24.0)

* Do not write an empty export file if no columns are selected.
  Also fix the export to only use active records for jsonlines.

# 2024-01-31 (5.23.4)

* Bugfix in _is_valid_sql

# 2024-01-25 (5.23.3)

* Fix in _is_valid_sql to fix materialized view problem.

# 2024-01-23 (5.23.2)

* Fix to the _get_scopes to return the correct scopes for both dataset, table
  and table fields.

# 2024-01-22 (5.23.1)

* Fix the storage of datasettables.display_field
  (an old copy/paste error in the codebase)

# 2024-01-12 (5.23.0)

* Modified create_views functions to support materialized views

# 2024-01-10 (5.22.0)

* Add `enable_export` column to the `dataset` model to be able
  to configure the exports per dataset.

# 2024-01-08 (5.21.2)

* Remove the Django >= 4.2 pinning, because DSO is still on Django 3.x.
  Later on, we can migrate both schematools and DSO simultaneous to >= 4.2

# 2023-12-28 (5.21.1)

* Fix auth property for subfields. The subfields do not have
  scopes, however, a scope can be defined on the parent field.

# 2023-12-20 (5.21.0)

* Added an extra helper method to user-scopes to determine
  if one of the fields has a scope that is blocking access.

# 2023-12-15 (5.20.1)

* Some old definitions (gebieden.stadsdelen) are using temporal relations
  defined as a plain string instead of an objects. The exporter
  need to take this into account.

# 2023-12-15 (5.20.0)

* Change export to only use active records for csv and jsonlines,
  so, no historical records. Also brought the export more in line
  with the csv export of the DSO-API:
  * headers using capitalize()
  * date-time in iso notation
  * foreign keys only with an `identificatie` (no `volgnummer`)

# 2023-12-05 (5.19.1)

* Updated Django version > 4.2
* Updated the github workflow to use postgres14 image

# 2023-12-01 (5.19.0)

* Improve possibility to use git commit hashes when creating SQL migrations
  from amsterdam schema table definitions. Now also supports schemas
  with table definitions in separate files.

# 2023-12-01 (5.18.0)

* Add possibility to use git commit hashes when creating SQL migrations
  from amsterdam schema table definitions.

# 2023-11-24 (5.17.18)

* Bugfix: Update nested table when nested field name has underscore.
* Bugfix: Update parent table when parent table has shortname for update events.
* Bugfix: Only check for row existence when table exists.

# 2023-10-18 (5.17.17)

* Bugfix: Ignore id when copying data from temp table to main table for nested tables.

# 2023-10-18 (5.17.16)

* Bugfix: Snake case temp table schema name in EventProcessor.

# 2023-10-18 (5.17.15)

* Bugfix: Don't try to create schema if schema already exists. Fails on 'create schema'
  permissions.

# 2023-10-18 (5.17.14)

* Bugfix: Fixed issue where duplicate indexes were created

# 2023-10-06 (5.17.13)

* Bugfix: Cache nested tables in EventProcessor.

# 2023-10-06 (5.17.12)

* Bugfix: Reset last eventid after a manually aborted full load sequence.

# 2023-10-05 (5.17.11)

* Bugfix: Fix full event loads for relation tables referencing tables with shortname.

# 2023-10-05 (5.17.10)

* Bugfix: Fixed view_data insertion into datasets.dataset

# 2023-10-05 (5.17.9)

* Bugfix: Fixed case where nested table has a parent table that uses shortname.

# 2023-10-04 (5.17.8)

* Bugfix: Fixed bug in _is_valid_sql.
* Bugfix: Assigned create and usage rights to write_user for creating views.

# 2023-09-26 (5.17.7)

* Bugfix: Fix error in permissions script, introduced a `view_owner`
  role that owns all views.

# 2023-09-25 (5.17.6)

* Bugfix: Fix error when nested object in event is null.

# 2023-09-25 (5.17.5)

* Bugfix: Fix error when relation table is not present during a relation full load.
* Bugfix: Fix error when trying to update relation from None value.

# 2023-09-23 (5.17.4)

* Bugfix: update nested tables in EventProcessor.

# 2023-09-21 (5.17.3)

* Bugfix: check for required permissions was not taking the `OPENBAAR`
  scope into account in the correct way.

# 2023-09-16 (5.17.2)

* Fix: Cast datetime type to string, because of a out-of-range year in bag_panden.

# 2023-09-16 (5.17.1)

* Bugfix: Fix error when invalid table is entered in derivedFrom paramter
* Bugfix: Fixed error in detecting if write user exists

# 2023-09-14 (5.17.0)

* Feature: Added create-views command to django management commands to facilitate creating views.

# 2023-09-14 (5.16.1)

* Bugfix: Ignore empty input lines in NDJSONImporter.

# 2023-09-07 (5.16.0)

* Feature: Use dataset-specific schema to store temporary full load tables.
* Bugfix: Update main table relations after full load of relation table.

# 2023-09-07 (5.15.1)

* Bugfix: Fix case of updating parent table where two relations exist where the name of one
  relation is a prefix of the other relation.

# 2023-09-06 (5.15.0)

* Feature: Added the option `--additional-grants` to the
  `schema permissions apply` script to be able to set grants
  for non-amsterdam-schema tables. This is needed for the `datasets_*` tables,
  because on Azure these tables are accessed in PostgreSQL from a user
  (or the anonymous) account and the `scope_openbaar` scopt has to be granted for
  these tables.

# 2023-09-05 (5.14.2)

* Bugfix: For the edge case that the dataset has the id `datasets`
  the validator was not behaving correctly. That has now been fixed.

# 2023-08-30 (5.14.1)

* Bugfix: Fix missing fields in through table (second try).

# 2023-08-28 (5.14.0)

* Feature: EventProcessor: Process events for which no relation table exists, does update parent table.

# 2023-08-22 (5.13.4)

* Bugfix: Fix missing fields in through table.
  If a relation has extra properties defined on the relation,
  these properties should also be available on the through table that is
  created for this relation.

# 2023-08-16 (5.13.3)

* Bugfix: Altered UnlimitedCharField to not throw an exception when max_length is found in kwargs

# 2023-07-24 (5.13.2)

* Bugfix: nullable_int faker did not play well with enums, is now fixed.
* Added cli option to mocker to limit the tables.

# 2023-07-13 (5.13.1)

* Feature: EventProcessor: Track processed event ids now for full load sequences as well.

# 2023-07-13 (5.13.0)

* Feature: EventProcessor: Track processed event ids to avoid duplicate processing and key collisions.

# 2023-06-30 (5.12.5)

* Bugfix: Fix constructing id's for tables where the id keys contain underscores.

# 2023-06-21 (5.12.4)

* Bugfix: Removed a check for datasets with status beschikbaar in schematools/permissions/db.py set_dataset_read_permissions.
* Bigfix: Changed tests/test_export.py test_jsonlines_export to account for percision differences

# 2023-06-09 (5.12.3)

* Bugfix: Use engine.connect() instead of engine.execute() directly. Not supported anymore in SQLAlchemy 1.4.
* Bugfix: Use column names in INSERT INTO statement instead of column positions.

# 2023-06-08 (5.12.2)

* Fix bug in event processor. Use shortname attribute when updating parent table.

# 2023-06-08 (5.12.1)

* Fix bug in event processor. Don't try to update parent tables for relation tables of n:m relations.

# 2023-06-07 (5.12.0)

* Implement logic to recover from failed event messages

# 2023-06-05 (5.11.6)

* Two small fixes to make `sqlmigrate_schema` work:
  * requires_system_checks needs to be a list (from Django 1.4)
  * list of datsets need to be a set when calling Django schema migrate API

# 2023-05-24 (5.11.5)

* Patch to fix custom implementation of UnlimitedCharField.max_length

# 2023-05-24 (5.11.4)

* Recognize more than 2 consecutive capital letters as word boundaries
* Fix database column naming in model mocker class construction

# 2023-05-24 (5.11.3)

* Fix handling of geometry fields containing underscores in the attribute name.
* Add utility cli commands for case-changes (snake, camel).

# 2023-05-23 (5.11.2)

* Make export to csv/jsonlines less memory hungry.

# 2023-05-17 (5.11.1)

* Add serialization of Decimal for orjson.dump() in exporter.

# 2023-05-16 (5.11.0)

* Add option ``ind_create_pk_lookup`` to ``EventsProcessor``, to skip
  expensive index creation.

# 2023-05-10 (5.10.2)

* Add UUID column type for introspection of PostgreSQL db.

# 2023-05-08 (5.10.1)

* Add a `--to-snake-case` option to the `schema show dataset[table]` cli functions.

# 2023-05-04 (5.10.0)

* Add support for loading events in batches.
  Extract initialisation and finalisation into separate methods to improve performance.
  Cache initialised tables.

# 2023-04-20 (5.9.3)

* Disable the versioning that creates postgresql schemas for new tables.
  This functionality is not fully completed and accepted and is now
  blocking the event processing code.

# 2023-04-13 (5.9.2)

* Skip index creation on temporary full load table from event importer.
* Fix truncate bug that truncated all associated tables when updating a relation table.

# 2023-04-07 (5.9.1)

* Add support for `first_` and `last_of_sequence` headers for event importer.

# 2023-04-06 (5.9.0)

* Simplification of the events importer. Relations are now imported as separate objects.

# 2023-04-05 (5.8.6)

* Apply some small fixes to cli commands and update template used to generate schema by introspection.

# 2023-04-04 (5.8.5)

* Exclude all array-type fields during exports.

# 2023-04-03 (5.8.4)

* Add cli commands to list schemas and tables.

# 2023-03-30 (5.8.3)

* Workaround for DSO-API docs not loading.

# 2023-03-28 (5.8.2)

* Fix condition for through tables for a 1-N relation.

# 2023-03-22 (5.8.1)

* Pin SQLAlchemy to >= 1.4, < 2.0 to make schematools usable
  from Airflow 2.4.1.

# 2023-03-22 (5.8.0)

* Add export cli commands to export geopackages, csv and jsonlines.

# 2023-03-20 (5.7.0)

* Through tables for a 1-N relation is now based on the fact that
  the object field definition in the schema has additional attributes
  that are not part of the relation key.

# 2023-03-08 (5.6.12)

* Security fix: authorisation on fields with subfields was incorrectly
  handled.

# 2023-02-27 (5.6.11)

* The ``schema validate`` command was fixed to work with v2 publishers.
* Validation errors are reporting in a hopefully more readable format.
* ``enum`` values in schemas are now type-checked during validation.

# 2023-02-22 (5.6.10)

* Require SQLAlchemy <= 1.12.5

# 2023-02-21 (5.6.9)

* Fix structural validation of publisher references by not inlining them in the json held against the metaschema.

# 2023-02-14 (5.6.8)

* Pin pg-grant to 0.3.2 to stay compatible with SQLAlchemy

# 2023-02-07 (5.6.7)

* Bugfix Dataset.json not properly dereferencing publisher property

# 2023-02-07 (5.6.6)

* Fix names for the subfields of an objectfield. These names need a prefix,
  because they are exposed externally in the DSO API.

# 2023-02-01 (5.6.5)

* Print error path as is from batch-validate.
* Bugfix for loader methods ``get_publisher`` and ``get_all_publishers``.
* Dataset.publisher returns publisher object irrespective of schema version.

# 2023-01-30 (5.6.4)

* Add whitelist to exclude certain datasets from the path-id validator.

# 2023-01-30 (5.6.3)

* Pin SQLAlchemy to a version smaller than 1.4.0, because `pg_grant` breaks on
  a higher version.

# 2023-01-25 (5.6.2)

* Bugfix for for name clashes that occur in Django ORM relation fields
  when two versions of the same dataset are deployed next to eachother.

# 2023-01-24 (5.6.1)

* Bugfix for regression which caused dataset id to be matched with the path of a table
when the validated schemafile is a table.

# 2023-01-23 (5.6.0)

* Feature added to enable use of object fields in amsterdam schema.
  Those fields are flattened in the relational schema (added to the parent table).
  Furthermore, a second type of object field with `"format": "json"` has been added.
  For those fields an opaque json blob will be added in the relational database.

# 2023-01-17 (5.5.2)

* Correctly resolve the publisher URL, regardless of whether there is a trailing slash

# 2023-01-16 (5.5.1)

* ``schema batch-validate`` now produces more readable error messages.

# 2023-01-13 (5.5.0)

* Bugfix in CLI batch_validate that caused validation to stop at the first invalid schema
* Bugfix in CLI batch_validate that caused dataset.json files in nested directories to be unresolvable

SUPPORTED METASCHEMAS: 1 2

# 2023-01-10 (5.4.0)

* The `schema ckan` command was changed to generate unique (we hope) titles
* Bugfix for getting pubishers from an online index
* Bugfix in publisher validation logging

SUPPORTED METASCHEMAS: 1 2

# 2022-12-21 (5.3.0)

* Bugfix in batch_validate that treats extra_meta_schema_url as an argument instead of an option.
* Add pre-commit hook for validating publishers

SUPPORTED METASCHEMAS: 1 2

Note that support is not guaranteed yet, for now this a declaration of intention. Any bugs should be reported.

# 2022-12-20 (5.2.0)

* Support loading and validating publishers from the schema-server.
* Make schematools aware of the metaschema major versions it can work with.
* Support for attempting validation against multiple metaschemas.

SUPPORTED METASCHEMAS: 1 2

# 2022-12-19 (5.1.6)

* Several minor fixes to tests.
* Removal of unused DatasetSchema.identifier property
* Add `neuronId` is mapping needed for through table identifiers

# 2022-12-14 (5.1.5)

* Mocked schemas now use properly camel-cased field names.
* Relations can be primary keys.
* The command `schema batch-validate` now works on table files as well as
  `dataset.json` files.

# 2022-12-13 (5.1.4)

* Fix importing schema files by using a relative path.
* Fix `related_dataset_schema_ids` to also detect changes in nested objects.
* Fix `DatasetTableSchema.get_fields()` to return cached instances too.
* Fix `verbose_name` of `GeometryField` in Django ORM, which reused globally defined data.
* Fix performance of iterating over subfields, no longer needs to load related tables.
* Added `DatasetFieldSchema.is_nested_object` property.
* Normalized exceptions for missing datasets/tables/fields:
  * The `DatasetNotFound` exception extends from `SchemaObjectNotFound`.
  * Added `DatasetTableNotFound` and `DatasetFieldNotFound`.
  * There is no need for `except (DatasetNotFound, SchemaObjectNotFound)` code, it can all be `except SchemaObjectNotFound:`.
* Cleanup Django model field creation logic.
* Cleanup SQLAlchemy column creation logic.
* The schema validator now rejects tables with both an 'id' field and a composite primary key.

# 2022-12-01 (5.1.3)

* Fix `limit_tables_to` issue with crash in index creation for skipped tables.
* Fix `limit_tables_to` issue for M2M relations, now reports the table is not available.
* Fix SRID value for SQLAlchemy geometry columns (were always RD/NEW).
* Fix CKAN upload to skip datasets that are marked as "not available".
* Improved 3D coordinate system detection, and added more common SRID values.
* Improved naming of geometry column index to be consistent with other generated indices.

# 2022-11-24 (5.1.2)

* Fix `BaseImporter.generate_db_objects()` to handle properly snake-cased table identifiers values for table creation.
* Improve the underlying `tables_factory()` logic to support snake-cased table identifiers for all remaining parameters.

# 2022-11-22 (5.1.1)

* Improve `limit_tables_to` to accept snake-cased table identifiers, which broke Airflow jobs.
  This addresses an inconsistency between parameters, where `BaseImporter.generate_db_objects()`
  allowed snake-cased identifiers for `table_id`, but needed exact-cased values for `limit_tables_to`.

# 2022-11-21 (5.1)

A big change in schema loading.

This mostly affects unit tests in other projects, or files that do custom schema loading.
Unit test code should preferably use a `schema_loader` instance per test run,
as all datasets are only cached within the same loader instance now.

* Added `schematools.loaders.get_schema_loader()` that provides a single object instance for loading.
* Added `DatasetSchema.table_versions` mapping to access other table versions by name.
* Added `Record.source` attribute to `BaseImporter.load_file()` and `parse_records()` return values.
  This allows callers to inspect the source record, e.g. for cursor handling.
* Removed `TableVersions` injection in dataset schema data. Tables are now loaded on demand.
* Removed internal global dataset cache, datasets are only cached per loader.
* Removed ununsed functions in `schematools.utils`.
* Deprecated loading functions in `schematools.utils`, use `schematools.loaders` instead.

# 2022-11-15 (5.0.2)

* Using `BigAutoField` for all identifier fields now by default.
* Fixed Django system check warnings for `AutoField`/`BigAutoField` migration changes.
* Fixed CKAN metadata upload to <https://data.overheid.nl/> for datasets without a description or title.

# 2022-11-02 (5.0.1)

* Added validation check to prevent field names from being prefixed with their table or dataset name.
* Fixed Django ``db_column`` for subfields that use a shortname (regression by 5.0).
* Fixed dependency pinning of shapely to 1.8.0

# 2022-10-31 (5.0)

A major new release that cleans up various internal API's.

* Added many improvements to creating mock data.
* Changed CLI arguments for mocking to be more intuitive.
* Changed schema loaders to return relative paths instead of dataset ID's.
* Changed test runner to skipping tests that require the database.
* Completely rewrote the NDJSON importer for simplicity.
* Completely rewrote database index creation for simplicity.
* Fixed shortname leaking via ``Dataset{Table,Field}Schema.name`` attributes (also see PR #332 and #344).
* Fixed display/geometry field notation as exposed via ``dataset_field`` table.
* Fixed importing datasets from the filesystem that are namespaced inside a subfolder.
* Fixed using schemaloader in Django management commands.
* Fixed ``saloger`` fixture leaking to every other test, flooding the console.
* New API's:

  * ``DatasetSchema``:

    * ``python_name`` (formats as ClassName)
    * ``db_name`` (formats in snake\_case)

  * ``DatasetTableSchema``:

    * ``python_name`` (formats as ClassName)
    * ``short_name``
    * ``through_fields`` (for through tables)
    * ``temporal.identifier_field``
    * ``main_geometry_field``
    * ``identifier_fields``

  * ``DatasetFieldSchema``:

    * ``python_name``
    * ``is_identifier_part``
    * ``is_subfield``
    * ``srid``
    * ``related_fields``
    * ``nested_table``
    * ``through_table``

* Changed API's:

  * ``DatasetTableSchema``:

    * ``display_field`` returns actual field now.
    * ``temporal.dimensions`` returns actual fields now.
    * ``db_name()`` => ``db_name``   became a property for the typical common usage.
    * ``db_name_variant()``          provides the versioned-table support

  * ``DatasetFieldSchema``:

    * ``db_name()`` => ``db_name``  - became a property for consistency
    * ``is_temporal`` => ``is_temporal_range``
    * ``get_subfields()`` => ``subfields``   - no longer needs prefixes.

* Moved ``to_snake_case()`` / ``toCamelCase()`` imports to ``schematools.naming``
* Deleted obsolete / unused functions:

  * ``DatasetTableSchema.name`` (use the ``id``, ``db_name``, or ``python_name`` instead).
  * ``get_dimension_fieldnames()``
  * ``get_through_tables_by_id()``
  * ``get_fields_by_id()``
  * ``shorten_name()``
  * ``_get_fk_fields()``

* Removed ``DatasetTableSchema.get_subfields(add_prefixes=True)`` logic as the new naming attributes address that.
* Removed unused Docker stuff in ``consumer/`` folder.
* Removed ``more-itertools`` dependency.
