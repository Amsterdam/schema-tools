from __future__ import annotations

import json

import pytest
from django.core.management import call_command
from django.db import connection

from schematools.contrib.django.management.commands.create_views import (
    _clean_sql,
    _create_role_if_not_exists,
    _execute_multi_sql,
)
from schematools.contrib.django.models import Dataset
from schematools.loaders import CachedSchemaLoader
from tests.test_graph_repository import _repository, _table, _write_json


@pytest.fixture
def view_repository(tmp_path):
    _repository(tmp_path)
    dataset_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    dataset = json.loads(dataset_path.read_text())
    view = _table("summary", {})
    view["derivedFrom"] = ["beta:places"]
    dataset["versions"]["v1"]["tables"].append(view)
    _write_json(dataset_path, dataset)
    (dataset_path.parent / "dataset.sql").write_text(
        "CREATE VIEW alpha_summary_v1 AS SELECT id FROM beta_places_v1;"
    )

    call_command("import_publishers", schema_url=tmp_path)
    call_command("import_scopes", schema_url=tmp_path)
    with connection.cursor() as cursor:
        _create_role_if_not_exists(cursor, "scope_public")
        _create_role_if_not_exists(cursor, "scope_openbaar")
    return tmp_path


@pytest.mark.django_db
class TestCreateViews:
    def test_import_schemas_creates_views_from_graph_and_sidecar(
        self, view_repository, monkeypatch
    ) -> None:
        def fail_on_legacy_loading(*args, **kwargs):
            pytest.fail("View import must not load legacy schema wrappers.")

        monkeypatch.setattr(CachedSchemaLoader, "get_dataset", fail_on_legacy_loading)

        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            create_views=True,
        )

        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO beta_places_v1 (id) VALUES ('source')")
            cursor.execute("SELECT id FROM alpha_summary_v1")
            assert cursor.fetchall() == [("source",)]
            cursor.execute(
                """
                SELECT roles.rolname
                FROM pg_class AS objects
                JOIN pg_roles AS roles ON roles.oid = objects.relowner
                WHERE objects.relname = 'alpha_summary_v1'
                """
            )
            assert cursor.fetchone() == ("write_alpha",)

    def test_import_updates_view_schema_through_view_plan(self, view_repository) -> None:
        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            create_views=True,
        )
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO beta_places_v1 (id) VALUES ('source')")

        dataset_path = view_repository / "datasets" / "alpha" / "dataset.json"
        dataset = json.loads(dataset_path.read_text())
        view = next(
            table
            for table in dataset["versions"]["v1"]["tables"]
            if table["id"] == "summary"
        )
        view["schema"]["properties"]["label"] = {"type": "string"}
        _write_json(dataset_path, dataset)
        (dataset_path.parent / "dataset.sql").write_text(
            "CREATE OR REPLACE VIEW alpha_summary_v1 AS "
            "SELECT id, 'summary'::text AS label FROM beta_places_v1;"
        )

        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            create_views=True,
        )

        with connection.cursor() as cursor:
            cursor.execute("SELECT id, label FROM alpha_summary_v1")
            assert cursor.fetchall() == [("source", "summary")]

    @pytest.mark.parametrize(
        ("migrate_tables", "create_tables"),
        [(False, False), (False, True), (True, False), (True, True)],
    )
    def test_import_views_support_existing_table_option_combinations(
        self, view_repository, monkeypatch, migrate_tables, create_tables
    ) -> None:
        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            migrate_tables=False,
        )

        def fail_on_legacy_loading(*args, **kwargs):
            pytest.fail("View import must not load legacy schema wrappers.")

        monkeypatch.setattr(CachedSchemaLoader, "get_dataset", fail_on_legacy_loading)
        call_command(
            "import_schemas",
            view_repository,
            create_views=True,
            migrate_tables=migrate_tables,
            create_tables=create_tables,
        )

        with connection.cursor() as cursor:
            cursor.execute("SELECT id FROM alpha_summary_v1")
            assert cursor.fetchall() == []

    @pytest.mark.parametrize("standalone", [False, True])
    def test_view_commands_skip_datasets_with_database_deployment_disabled(
        self, view_repository, standalone
    ) -> None:
        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            migrate_tables=False,
        )
        Dataset.objects.filter(name="alpha").update(enable_db=False)

        if standalone:
            call_command("create_views")
        else:
            call_command(
                "import_schemas",
                view_repository,
                create_views=True,
                create_tables=False,
                migrate_tables=False,
            )

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = %s)",
                ["alpha_summary_v1"],
            )
            assert cursor.fetchone() == (False,)

    def test_invalid_view_sql_is_skipped(self, view_repository, capsys) -> None:
        sidecar = view_repository / "datasets" / "alpha" / "dataset.sql"
        sidecar.write_text(
            "CREATE VIEW alpha_summary_v1 AS SELECT missing FROM beta_places_v1;"
        )

        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            create_views=True,
        )

        assert "Invalid SQL for view alpha_summary_v1" in capsys.readouterr().err
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = %s)",
                ["alpha_summary_v1"],
            )
            assert cursor.fetchone() == (False,)

    def test_view_creation_requires_source_permissions(self, view_repository, capsys) -> None:
        beta_path = view_repository / "datasets" / "beta" / "dataset.json"
        beta = json.loads(beta_path.read_text())
        beta["auth"] = {"$ref": "scopes/agency/secret"}
        _write_json(beta_path, beta)
        _write_json(
            view_repository / "scopes" / "agency" / "secret.json",
            {
                "id": "SECRET",
                "type": "scope",
                "name": "Secret",
                "owner": {"$ref": "publishers/agency"},
            },
        )
        call_command("import_scopes", schema_url=view_repository)
        with connection.cursor() as cursor:
            _create_role_if_not_exists(cursor, "scope_secret")

        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            create_views=True,
        )

        assert "Required permissions for view alpha_summary_v1" in capsys.readouterr().err
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = %s)",
                ["alpha_summary_v1"],
            )
            assert cursor.fetchone() == (False,)

    def test_execute_multi_sql_executes_multiple_statements(self) -> None:
        view_sql = """
            CREATE TABLE element (
                id int,
                name varchar(255)
            );

            INSERT INTO element (id, name) VALUES (1, 'name');
            SELECT * FROM element;
        """
        with connection.cursor() as cursor:
            sql = _clean_sql(view_sql)
            _execute_multi_sql(cursor, sql)
            result = cursor.fetchall()
            assert result == [(1, "name")]

    def test_execute_multi_sql_executes_single_statement(self, afvalwegingen_dataset) -> None:
        view_sql = "SELECT name FROM datasets_dataset;"
        with connection.cursor() as cursor:
            sql = _clean_sql(view_sql)
            _execute_multi_sql(cursor, sql)
            result = cursor.fetchall()
            assert result == [("afvalwegingen",)]

    def test_create_views_uses_catalog_graph_and_stored_sidecar(
        self, view_repository, monkeypatch
    ) -> None:
        view_sql = """
        CREATE MATERIALIZED VIEW IF NOT EXISTS alpha_summary_v1 AS
        SELECT id
        FROM public.beta_places_v1;

        REFRESH MATERIALIZED VIEW alpha_summary_v1;
        """
        sidecar = view_repository / "datasets" / "alpha" / "dataset.sql"
        sidecar.write_text(view_sql)
        call_command(
            "import_schemas",
            view_repository,
            create_tables=True,
            migrate_tables=False,
        )
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO beta_places_v1 (id) VALUES ('source')")

        def fail_on_legacy_loading(*args, **kwargs):
            pytest.fail("Standalone view creation must not load legacy schema wrappers.")

        monkeypatch.setattr(CachedSchemaLoader, "get_dataset", fail_on_legacy_loading)
        call_command("create_views")

        with connection.cursor() as cursor:
            cursor.execute("SELECT id FROM alpha_summary_v1;")
            assert cursor.fetchall() == [("source",)]
            cursor.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_matviews WHERE matviewname = %s)",
                ["alpha_summary_v1"],
            )
            assert cursor.fetchone() == (True,)
