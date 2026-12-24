from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from django.core.management import BaseCommand, CommandError
from django.db import DatabaseError, ProgrammingError, connection, transaction
from django.db.backends.utils import CursorWrapper
from psycopg import sql
from sqlparse import split

from schematools.contrib.django.models import Dataset
from schematools.db.layout import Layout, plan_layout
from schematools.domain.graph import DatabaseGraphRepository
from schematools.domain.graph.objects import Dataset as GraphDataset
from schematools.domain.graph.objects import Graph, Table
from schematools.naming import to_snake_case


@dataclass(frozen=True)
class ViewPlan:
    target_name: str
    view_sql: str | None
    write_role_name: str
    required_permissions: frozenset[str]
    dataset_auth: frozenset[str]
    materialized_auth: frozenset[str]


class Command(BaseCommand):
    help = "Create the views based on the uploaded Amsterdam schema's."
    requires_system_checks = []  # don't test URLs (which create models)

    def handle(self, *args, **options):
        graph = DatabaseGraphRepository().materialize()
        layout = plan_layout(graph)
        sidecars = dict(Dataset.objects.db_enabled().values_list("name", "view_data"))
        selected = [
            dataset_id for dataset_id in graph.datasets if to_snake_case(dataset_id) in sidecars
        ]
        sidecar_sql = {
            dataset_id: sidecars[to_snake_case(dataset_id)] for dataset_id in selected
        }
        plans = plan_views(
            graph,
            layout,
            sidecar_sql,
            selected,
            dict.fromkeys(selected, True),
        )
        create_views(self, plans)


def _is_valid_sql(
    view_sql: str, write_role_name: str, view_owner_name: str, required_permissions: frozenset[str]
) -> bool:
    """Try and execute the SQL return true if it succeeds, rollback the transaction."""
    try:
        with transaction.atomic():
            sid = transaction.savepoint()
            with connection.cursor() as cursor:
                cursor.execute("SET statement_timeout = 5000;")
                _create_users(cursor, write_role_name, view_owner_name)
                _set_grants(
                    cursor,
                    write_role=write_role_name,
                    view_owner=view_owner_name,
                    required_permissions=required_permissions,
                )
                cursor.execute(
                    sql.SQL("SET ROLE {write_role_name}")
                    .format(write_role_name=sql.Identifier(write_role_name))
                    .as_string()
                )
                # Should not fail
                _execute_multi_sql(cursor, view_sql)
            transaction.savepoint_rollback(sid)
    except Exception:  # noqa: BLE001
        return False
    return True


def _table_scopes(dataset: GraphDataset, table: Table) -> frozenset[str]:
    scopes = dataset.scopes | table.scopes
    for field in table.fields:
        scopes |= field.scopes
    return frozenset(scope.id for scope in scopes)


def _get_required_permissions(graph: Graph, table: Table) -> frozenset[str]:
    all_scopes = set()
    for relation in table.derived_from:
        dataset_id, table_id = relation.split(":")
        dataset = graph.get_dataset(dataset_id)
        source_table = dataset.get_table_by_id(table_id)
        all_scopes.update(_table_scopes(dataset, source_table))
    if len(all_scopes) > 1:
        all_scopes.discard("OPENBAAR")
    return frozenset(all_scopes)


def plan_views(
    graph: Graph,
    layout: Layout,
    sidecar_sql: Mapping[str, str | None],
    selected_dataset_ids: Iterable[str],
    enabled: Mapping[str, bool],
) -> list[ViewPlan]:
    """Resolve view targets and policy inputs without reading schema wrappers."""
    plans = []
    for dataset_id in selected_dataset_ids:
        if not enabled[dataset_id]:
            continue
        dataset = graph.get_dataset(dataset_id)
        version = dataset.get_version(dataset.default_version)
        for table in version.tables:
            if not table.derived_from:
                continue
            plans.append(
                ViewPlan(
                    layout.table(dataset.id, version.id, table.id).name,
                    sidecar_sql[dataset_id],
                    f"write_{to_snake_case(dataset.id)}",
                    _get_required_permissions(graph, table),
                    frozenset(scope.id for scope in dataset.scopes),
                    _table_scopes(dataset, table),
                )
            )
    return plans


def _check_required_permissions_exist(
    view_dataset_auth: frozenset[str], required_permissions: frozenset[str]
) -> bool:
    """Check if the required permissions exist in the table and dataset auth.

    Args:
        view_dataset_auth (frozenset[str]): The auth parameter of the dataset the view is in.
        required_permissions (frozenset[str]): The required permissions for the view.

    returns:
        bool: True if all required permissions exist in the view dataset auth, False if not.

    """

    return required_permissions <= (view_dataset_auth | {"OPENBAAR"})


def _execute_multi_sql(cursor: CursorWrapper, sql_string: str):
    # There may be multiple sql statements
    statements = split(sql_string)
    for statement in statements:
        cursor.execute(statement)


def _clean_sql(sql) -> str:
    """Clean the SQL to make it easier to parse."""

    return sql.replace("\n", " ").strip()


def _create_role_if_not_exists(cursor, role_name):
    # Create the role if it doesn't exist
    cursor.execute(
        sql.SQL("SELECT 1 FROM pg_roles WHERE rolname={role_name}").format(
            role_name=sql.Literal(role_name)
        )
    )

    role_exists = cursor.fetchone()
    if not role_exists:
        cursor.execute(
            sql.SQL("CREATE ROLE {role_name}").format(role_name=sql.Identifier(role_name))
        )


def _set_grants(
    cursor: CursorWrapper,
    *,
    write_role: str,
    view_owner: str,
    required_permissions: frozenset[str],
):
    # Grant usage and create on schema public to write role
    cursor.execute(
        sql.SQL("GRANT usage,create on schema public TO {write_role}")
        .format(write_role=sql.Identifier(write_role))
        .as_string()
    )
    cursor.execute(
        sql.SQL("GRANT SELECT on ALL TABLES in schema public TO {write_role}")
        .format(write_role=sql.Identifier(write_role))
        .as_string()
    )
    cursor.execute(
        sql.SQL("GRANT {view_owner} TO current_user")
        .format(view_owner=sql.Identifier(view_owner))
        .as_string()
    )
    cursor.execute(
        sql.SQL("GRANT {write_role} TO {view_owner}")
        .format(write_role=sql.Identifier(write_role), view_owner=sql.Identifier(view_owner))
        .as_string()
    )

    # Loop though all required permissions and and grant them to the
    # write user
    for scope in required_permissions:
        scope = f"scope_{scope.replace('/', '_').lower()}"
        if scope:
            cursor.execute(
                sql.SQL("GRANT {scope} TO {write_role}")
                .format(
                    scope=sql.Identifier(scope),
                    write_role=sql.Identifier(write_role),
                )
                .as_string()
            )

    cursor.execute(
        sql.SQL("GRANT scope_openbaar TO {write_role}")
        .format(write_role=sql.Identifier(write_role))
        .as_string()
    )

    # Grant permissions on cron, so write role can create cron jobs for refreshing views.
    # Since for local tests we do not have pg_cron installed, we use a separate (nested)
    # transaction and rollback if it fails, otherwise the whole (outer) transaction fails.
    with transaction.atomic():
        sid = transaction.savepoint()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    sql.SQL("GRANT USAGE ON SCHEMA cron TO {write_role}")
                    .format(write_role=sql.Identifier(write_role))
                    .as_string()
                )
        except ProgrammingError:
            transaction.savepoint_rollback(sid)


def _create_users(cursor, *args):
    for rolename in args:
        # Check if write role exists and create if it does not
        _create_role_if_not_exists(cursor, rolename)


def create_views(
    command: BaseCommand,
    view_plans: Iterable[ViewPlan],
) -> None:
    """Execute views after their metadata and table phases."""
    errors = 0
    command.stdout.write("Creating views")

    for view in view_plans:
        command.stdout.write(f"* Creating view {view.target_name}")
        if view.view_sql is None:
            raise ValueError(f"No SQL sidecar is available for view {view.target_name!r}.")
        view_sql = _clean_sql(view.view_sql)
        view_type = "materialized" if "materialized" in view_sql.lower() else "view"
        required_permissions = view.required_permissions
        if not _is_valid_sql(view_sql, view.write_role_name, "view_owner", required_permissions):
            command.stderr.write(f"  Invalid SQL for view {view.target_name}")
            continue

        view_dataset_auth = (
            view.dataset_auth if view_type == "view" else view.materialized_auth
        )
        if _check_required_permissions_exist(view_dataset_auth, required_permissions):
            try:
                with connection.cursor() as cursor:
                    _create_users(cursor, view.write_role_name, "view_owner")
                    _set_grants(
                        cursor,
                        write_role=view.write_role_name,
                        view_owner="view_owner",
                        required_permissions=required_permissions,
                    )

                    # Set the role before creating the view because the view is created
                    # with the permissions of the role
                    cursor.execute(
                        sql.SQL("SET ROLE {write_role_name}")
                        .format(write_role_name=sql.Identifier(view.write_role_name))
                        .as_string()
                    )

                    # Remove the view if it exists
                    # Due to the large costs of recreating materialized views,
                    # we only create and not drop them. When changes are made
                    # to the materialized view the view must be dropped manually.
                    if view_type != "materialized":
                        cursor.execute(
                            sql.SQL("DROP VIEW IF EXISTS {view_name} CASCADE")
                            .format(view_name=sql.Identifier(view.target_name))
                            .as_string()
                        )

                    # Create the view
                    _execute_multi_sql(cursor, view_sql)

                    # Reset the role to the default role
                    cursor.execute("RESET ROLE")

                    # Remove create and usage from write role
                    cursor.execute(
                        sql.SQL("REVOKE usage,create on schema public FROM {write_role_name}")
                        .format(write_role_name=sql.Identifier(view.write_role_name))
                        .as_string()
                    )

                    cursor.close()
            except (DatabaseError, ValueError) as e:
                command.stderr.write(f"  View not created: {e}")
                errors += 1
        else:
            command.stderr.write(
                f"  Required permissions for view {view.target_name}"
                " are not in the view dataset auth"
            )

    if errors:
        raise CommandError("Not all views could be created")
