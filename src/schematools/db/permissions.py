"""Derive and apply PostgreSQL grants from canonical graphs and physical layouts.

Schema scopes determine read grants, datasets receive write roles, and profiles
provide additional read grants. Database grants do not enforce mandatory request
filters or field-value transformations; those remain application responsibilities.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence

from pg_grant import PgObjectType
from pg_grant.sql import _Grant, grant
from psycopg import sql
from sqlalchemy import Connection, event, text
from sqlalchemy.engine import Engine

from schematools.db.layout import Column, Layout, PhysicalTable, plan_layout
from schematools.domain.graph.access import PUBLIC_SCOPE
from schematools.domain.graph.objects import Dataset, Graph, PermissionLevel, Profile, Scope
from schematools.naming import to_snake_case

# Create a module-level logger, so calling code can
# configure the logger, if needed.
logger = logging.getLogger(__name__)

existing_roles = set()  # note: used as global cache!
existing_sequences = {}

def _private_scopes(scopes):
    """Return the scopes other than the implicit public scope."""
    return frozenset(scope for scope in scopes if scope.id != PUBLIC_SCOPE)


def apply_schema_and_profile_permissions(
    engine: Engine,
    graph: Graph,
    *,
    verbose: int = 0,
    additional_grants: tuple[str, ...] = (),
) -> None:
    """Replace managed database grants using the graph as the authoritative input.

    Plan the default physical layout, revoke table and sequence privileges in
    ``public`` from all ``scope_*`` and ``write_*`` roles, and ensure the graph's
    scope roles and their ``.filtered`` variants exist. Revocation also affects
    datasets absent from the graph.

    Apply schema read and dataset write grants across all dataset versions,
    profile grants for each dataset's default version, then additional grants.
    Missing database relations produce notices and are skipped.

    Commit the changes together, or roll back and re-raise on failure. A nonzero
    ``verbose`` value logs SQL statements and PostgreSQL notices.
    """
    datasets = graph.datasets
    profiles = list(graph.profiles.values())
    layout = plan_layout(graph)

    if verbose:
        event.listen(engine, "before_cursor_execute", _before_cursor_execute)

    with engine.connect() as conn:
        try:
            revoke_schema_permissions(conn, verbose=verbose)
            for scope in graph.scopes.values():
                role = _scope_to_role(scope)
                filtered_role = f"{role}.filtered"
                _create_role_if_not_exists(conn, role, verbose=verbose)
                _create_role_if_not_exists(conn, filtered_role, inherits=role, verbose=verbose)

            apply_schema_permissions(conn, datasets, verbose=verbose, layout=layout)

            apply_profile_permissions(
                conn,
                profiles,
                datasets,
                verbose=verbose,
                layout=layout,
            )

            apply_additional_grants(conn, additional_grants, verbose=verbose)

            conn.commit()
        except Exception:
            conn.rollback()
            logger.warning("Session rolled back")
            raise
        finally:
            if verbose:
                event.remove(engine, "before_cursor_execute", _before_cursor_execute)


def _before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
    """Register a PostgreSQL notice logger if the connection has no notice handlers."""
    raw_connection = cursor.connection
    if not raw_connection._notice_handlers:
        raw_connection.add_notice_handler(_on_cursor_notice)


def _on_cursor_notice(diagnostic):
    """Log a PostgreSQL notice at INFO level."""
    logger.info(diagnostic.message_primary)


def _collect_dataset_write_grants(
    conn: Connection, dataset: Dataset, *, layout: Layout
) -> list[_Grant]:
    """Build write-role grants for all distinct physical tables of a dataset.

    Include SELECT, INSERT, UPDATE, DELETE, TRUNCATE, and REFERENCES privileges,
    plus sequence USAGE where an autoincrement sequence exists.
    """
    grantee = f"write_{to_snake_case(dataset.id)}"
    all_grants = []
    for table in layout.dataset_tables(dataset.id):
        all_grants.extend(
            _build_table_grants(
                conn,
                table,
                privileges=["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES"],
                grantees=[grantee],
            )
        )
    return all_grants


def _collect_dataset_grants(
    conn: Connection,
    dataset: Dataset,
    *,
    layout: Layout,
) -> list[_Grant]:
    """Build scope-role read grants across all physical tables of a dataset.

    Non-public table scopes override dataset scopes. Nested and through tables
    additionally inherit restrictions from their source field. Column scopes
    override those table defaults; flattened object fields also use their
    parent's scopes.

    When fields have separate restrictions, emit column grants rather than a
    table grant that would bypass them. Columns without separate restrictions
    retain the effective table scopes. The graph supplies ``OPENBAAR`` for public
    access.

    Use canonical layout origins to map fields to physical columns and ``conn``
    to discover any associated autoincrement sequence. This only builds grants;
    it does not execute them.
    """
    grants = []
    for table in layout.dataset_tables(dataset.id):
        origin = table.origin
        table_scopes = _private_scopes(origin.table.scopes) or dataset.scopes
        if origin.field is not None:
            table_scopes = _private_scopes(origin.field.scopes) or table_scopes
        column_scopes = {}
        for column in table.columns:
            field = column.field
            if field is None or column.origin.purpose in {
                "row-key",
                "parent",
                "through-source",
                "through-target",
            }:
                continue
            scopes = _private_scopes(field.scopes)
            if origin.field is not None and scopes == _private_scopes(origin.field.scopes):
                continue
            if field.parent_field is not None and origin.purpose == "authored":
                scopes = _private_scopes(field.parent_field.scopes) or scopes
            if scopes:
                column_scopes[column.name] = scopes

        # First process all fields, to know if any fields has a non-public scope
        protected_container = origin.purpose == "authored" and any(
            _private_scopes(field.scopes) for field in origin.table.fields
        )
        if column_scopes or protected_container:
            # When some fields have a specific scope,
            # grant statements need to be generated for each individual field.
            # After all, "GRANT SELECT ON 'table'" would bypass field-level access.
            for column in table.columns:
                scopes = column_scopes.get(column.name, table_scopes)
                if grantees := [_scope_to_role(scope) for scope in scopes]:
                    grants.extend(_build_field_grants(conn, table, column, grantees))
        elif grantees := [_scope_to_role(scope) for scope in table_scopes]:
            # Table-level read permissions
            grants.extend(_build_table_grants(conn, table, ["SELECT"], grantees))

    return grants


def _collect_profile_grants(
    conn: Connection,
    profile: Profile,
    datasets: Mapping[str, Dataset],
    *,
    layout: Layout,
) -> list[_Grant]:
    """Build profile read grants using each dataset's physical bindings.

    Ignore profile datasets absent from ``datasets``. Dataset-wide permissions
    cover all projections across versions, including nested and through tables;
    explicit table rules select default-version tables or field columns through
    the layout.

    Table rules with mandatory filter sets grant access to ``.filtered`` roles.
    The application must enforce those filters and any field-value restrictions:
    the generated database privilege is SELECT, not a value transformation.
    """
    grants = []
    grantees = [_scope_to_role(scope) for scope in profile.scopes]
    if not grantees:
        return []

    for profile_dataset in profile.datasets.values():
        if profile_dataset.id not in datasets:
            continue
        dataset = datasets[profile_dataset.id]
        default_tables = layout.version(dataset.id, dataset.default_version)
        dataset_tables = layout.dataset_tables(dataset.id)

        if profile_dataset.permissions.level >= PermissionLevel.LETTERS:
            # READ access on dataset level.
            # Giving read access to a whole dataset.
            for table in dataset_tables:
                grants.extend(_build_table_grants(conn, table, ["SELECT"], grantees))
        else:
            for profile_table in profile_dataset.tables.values():
                table = default_tables[profile_table.id]
                table_grantees = (
                    [f"{s}.filtered" for s in grantees]
                    if profile_table.mandatory_filtersets
                    else grantees
                )

                if profile_table.permissions:
                    # READ access on table level.
                    grants.extend(_build_table_grants(conn, table, ["SELECT"], table_grantees))
                else:
                    # READ access on field level.
                    for field, field_permissions in profile_table.field_permissions.items():
                        if field_permissions:  # sanity check
                            column = table.field_column(field)
                            grants.extend(_build_field_grants(conn, table, column, table_grantees))
    return grants


def _build_table_grants(
    conn: Connection,
    table: PhysicalTable,
    privileges: list[str],
    grantees: list[str],
) -> list[_Grant]:
    """Build table grants and any associated autoincrement sequence grants.

    Use sequence USAGE when INSERT is requested, otherwise sequence SELECT.
    """
    grants = [
        grant(
            privileges,
            type=PgObjectType.TABLE,
            target=table.name,
            grantee=grantee,
            schema=table.schema,
        )
        for grantee in grantees
    ]

    if sequence_name := _get_sequence_name(conn, table):
        grants.extend(
            grant(
                ["USAGE" if "INSERT" in privileges else "SELECT"],
                type=PgObjectType.SEQUENCE,
                target=sequence_name,
                grantee=grantee,
                schema=table.schema,
            )
            for grantee in grantees
        )
    return grants


def _build_field_grants(
    conn: Connection, table: PhysicalTable, field: Column, grantees: list[str]
) -> list[_Grant]:
    """Build column-level SELECT grants using the physical column name.

    Also grant sequence SELECT when the column is an autoincrement primary key.
    """
    grants = [
        grant(
            # NB. space after SELECT is significant!
            privileges=[f"SELECT ({field.name})"],
            type=PgObjectType.TABLE,
            target=table.name,
            grantee=grantee,
            schema=table.schema,
        )
        for grantee in grantees
    ]

    # Get PostgreSQL generated sequence for 'id' column that Django added.
    if field.primary and (sequence_name := _get_sequence_name(conn, table)):
        grants.extend(
            grant(
                privileges=["SELECT"],
                type=PgObjectType.SEQUENCE,
                target=sequence_name,
                grantee=grantee,
                schema=table.schema,
            )
            for grantee in grantees
        )
    return grants


def _collect_additional_grants(additional_grants: tuple[str, ...]) -> list[_Grant]:
    """Parse ``table:privilege[,privilege];role[,role]`` into grants in ``public``.

    Malformed separators are logged and raise ValueError. Privilege and role
    names are passed through to the grant builder for execution.
    """
    all_grants = []
    for additional_grant in additional_grants:
        try:
            table_name, grant_params = additional_grant.split(":")
            privileges_str, grantees_str = grant_params.split(";")
            privileges = privileges_str.split(",")
            grantees = grantees_str.split(",")
        except ValueError:
            logger.error(
                "Incorrect grant definition: `%r`,"
                "grant should have format"
                "<table_name>:<privilege_1>[,<privilege_n>]*;<grantee_1>[,grantee_n]*",
                additional_grant,
            )
            raise  #  re-raise to trigger rollback

        all_grants.extend(
            grant(
                privileges,
                PgObjectType.TABLE,
                table_name,
                _grantee,
                schema="public",
            )
            for _grantee in grantees
        )

    return all_grants


def apply_schema_permissions(
    conn: Connection,
    datasets: Mapping[str, Dataset],
    verbose: int = 0,
    *,
    layout: Layout,
) -> None:
    """Apply schema read grants and dataset write grants using the supplied layout.

    Cover all dataset versions, including nested and through tables, and create
    missing roles as needed. This does not revoke privileges or commit; the caller
    owns the transaction.
    """
    for dataset in datasets.values():
        all_grants = _collect_dataset_grants(conn, dataset, layout=layout)
        all_grants.extend(_collect_dataset_write_grants(conn, dataset, layout=layout))

        _execute_grants(conn, all_grants, verbose=verbose)


def apply_profile_permissions(
    conn: Connection,
    profiles: Sequence[Profile],
    datasets: Mapping[str, Dataset],
    verbose: int = 0,
    *,
    layout: Layout,
) -> None:
    """Apply profile read grants for the supplied datasets' default versions.

    Resolve tables and columns through ``layout`` and create missing scope roles
    and filtered roles as needed. Ignore profiles with no matching datasets.
    The caller owns the transaction and must enforce mandatory request filters.
    """
    dataset_ids = set(datasets.keys())
    profiles = [profile for profile in profiles if dataset_ids.intersection(profile.datasets)]
    # Retrieve all grants for the profiles
    all_grants = []
    for profile in profiles:
        all_grants.extend(_collect_profile_grants(conn, profile, datasets, layout=layout))

    _execute_grants(conn, all_grants, verbose=verbose)


def apply_additional_grants(
    conn: Connection,
    additional_grants: tuple[str, ...],
    verbose: int = 0,
):
    """Apply explicit ``table:privilege[,privilege];role[,role]`` grants in ``public``.

    Grantee roles must already exist. This does not create roles, revoke existing
    privileges, or commit the caller's transaction.
    """
    all_grants = _collect_additional_grants(additional_grants)
    for grant_statement in all_grants:
        _execute_grant(conn, grant_statement, verbose=verbose)


def revoke_schema_permissions(
    conn: Connection,
    verbose: int = 1,
):
    """Revoke table and sequence privileges in ``public`` from all managed roles.

    Select roles by their ``scope_`` or ``write_`` prefix, independently of any
    graph contents. Leave the roles themselves intact and do not commit.
    """
    pg_schema = "public"
    db_role_names = _get_all_role_names(conn)

    revoke_statements = [
        sql.SQL("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA {} FROM {}")
        .format(sql.Identifier(pg_schema), sql.Identifier(role_name))
        .as_string()
        for role_name in db_role_names
    ] + [
        sql.SQL("REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA {} FROM {}")
        .format(sql.Identifier(pg_schema), sql.Identifier(role_name))
        .as_string()
        for role_name in db_role_names
    ]

    # Execute all for this role
    for statement in revoke_statements:
        _execute_grant(conn, statement, verbose=verbose)


def _execute_grants(
    conn,
    all_grants: list[_Grant],
    verbose: int = 0,
) -> None:
    """Ensure grantee roles exist, then execute the supplied grants.

    Scope roles also receive a filtered variant inheriting the ordinary role.
    Write roles and grants containing UPDATE do not require a filtered variant.
    """
    for grant_statement in all_grants:
        role = grant_statement.grantee
        if "UPDATE" in grant_statement.privileges or role.startswith("write_"):
            # Write users don't need .filtered
            _create_role_if_not_exists(conn, role, verbose=verbose)
        else:
            # Make sure both the regular and ".filtered" variant exist.
            # Users with direct connection to the database only inherit from the regular roles.
            # The DSO-API code can switch to the ".filtered" version,
            # which grants extra access to tables that have mandatoryFilterSets.
            if role.endswith(".filtered"):
                app_role = role
                role = role[: -len(".filtered")]
            else:
                app_role = f"{role}.filtered"

            _create_role_if_not_exists(conn, role, verbose=verbose)
            _create_role_if_not_exists(conn, app_role, inherits=role, verbose=verbose)

        _execute_grant(conn, grant_statement, verbose=verbose)


def _execute_grant(
    conn: Connection, grant_statement: _Grant | str, verbose: int = 1
) -> None:
    """Execute a grant or revoke statement, reporting missing relations as notices."""
    if verbose:
        logger.info("Executed --> %s", grant_statement)
    sql_statement = f"""
        DO
        $$
            BEGIN
                {grant_statement};
            EXCEPTION
              WHEN undefined_table THEN
                RAISE NOTICE '%, skipping', SQLERRM USING ERRCODE = SQLSTATE;
            END
        $$
        """
    conn.execute(text(sql_statement))


def _create_role_if_not_exists(
    conn: Connection,
    role: str,
    inherits: str | None = None,
    verbose: int = 1,
) -> None:
    """Create a role with optional inheritance unless its name is already cached.

    Existing roles are left unchanged. Duplicate roles and missing inherited
    roles produce PostgreSQL notices rather than aborting the transaction.
    Cache attempted role names for the lifetime of the process.
    """
    if role not in existing_roles:
        create_role_statement = f'CREATE ROLE "{role}"'
        if inherits:
            # PostgreSQL note, there are 2 syntax versions:
            # - "CREATE ROLE child IN ROLE parent" - this adds a member.
            # - "CREATE ROLE parent ROLE child"    - this declares a group, with initial members.
            create_role_statement = f'{create_role_statement} IN ROLE "{inherits}"'

        sql_statement = f"""
            DO $$
            BEGIN
            {create_role_statement};
            EXCEPTION
             WHEN duplicate_object
             THEN RAISE NOTICE '%, skipping', SQLERRM USING ERRCODE = SQLSTATE;
             WHEN undefined_object
             THEN RAISE NOTICE '%, skipping', SQLERRM USING ERRCODE = SQLSTATE;
            END
            $$
        """
        if verbose:
            logger.info("Executed --> %s", create_role_statement)
        conn.execute(text(sql_statement))
        existing_roles.add(role)


def _get_sequence_name(conn: Connection, table: PhysicalTable) -> str | None:
    """Return the autoincrement sequence name, or None when no sequence is found.

    Skip database lookup for non-autoincrement primary keys. Cache lookup results,
    including missing sequences, by schema, table, and primary-key column.
    """
    if not table.primary_key.autoincrement:
        return None

    column = table.primary_key.name
    key = (table.schema, table.name, column)
    try:
        # Can't use lru_cache() as it caches 'session' too.
        return existing_sequences[key]
    except KeyError:
        row = conn.execute(
            text(
                "SELECT relname FROM pg_class "
                "WHERE oid = pg_get_serial_sequence(:table, :column)::regclass"
            ),
            {"table": f'"{table.schema}"."{table.name}"', "column": column},
        ).first()
        value = row[0] if row is not None and row[0] is not None else None
        if not value:
            logger.debug("No sequence found for %s.%s", table.name, column)
        existing_sequences[key] = value
        return value


def _get_all_role_names(conn: Connection) -> list[str]:
    """Return database role names beginning with ``scope_`` or ``write_``."""
    result = conn.execute(
        text(
            r"""
            SELECT rolname
            FROM pg_roles
            WHERE rolname LIKE 'scope\_%'
               OR rolname LIKE 'write\_%'
            """
        )
    )
    return [row[0] for row in result]


def _scope_to_role(scope: Scope | str) -> str:
    """Prefix a scope ID with ``scope_``, lowercasing it and replacing slashes."""
    id = scope.id if isinstance(scope, Scope) else scope
    return f"scope_{id.lower().replace('/', '_')}"
