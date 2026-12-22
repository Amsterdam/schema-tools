from __future__ import annotations

import json

import pytest
from django.core.management import call_command
from django.db import IntegrityError, connection
from django.utils import timezone

from schematools.contrib.django import models
from schematools.contrib.django.management.commands.import_schemas import Command
from schematools.db.catalog import project_graph
from schematools.domain.graph import DatabaseGraphRepository, JsonGraphRepository
from schematools.exceptions import DatasetTableNotFound
from tests.test_graph_repository import _repository, _write_json


@pytest.fixture
def metadata_repository(tmp_path):
    _repository(tmp_path)
    for path in (tmp_path / "datasets").glob("*/dataset.json"):
        data = json.loads(path.read_text())
        data["publisher"] = {"$ref": "/publishers/agency"}
        _write_json(path, data)
    catalog = project_graph(JsonGraphRepository(tmp_path).materialize())
    for path in (tmp_path / "publishers").glob("*.json"):
        data = json.loads(path.read_text())
        models.Publisher.objects.create(
            id=data["id"],
            name=data["name"],
            schema_data=path.read_text(),
            graph_snapshot=json.dumps(catalog.publishers[data["id"]]),
        )
    for path in (tmp_path / "scopes").glob("*/*.json"):
        data = json.loads(path.read_text())
        models.Scope.objects.create(
            id=data["id"],
            name=data["name"],
            schema_ref=path.relative_to(tmp_path).with_suffix("").as_posix(),
            schema_data=path.read_text(),
            graph_snapshot=json.dumps(catalog.scopes[data["id"]]),
        )
    return tmp_path


@pytest.mark.django_db
def test_metadata_import_persists_graph_and_catalog(metadata_repository):
    call_command(
        "import_schemas",
        metadata_repository,
        "--no-migrate-tables",
        "--no-create-tables",
    )

    alpha = models.Dataset.objects.get(name="alpha")
    assert alpha.graph_snapshot is not None
    assert alpha.path == "alpha"
    assert alpha.default_version == "v1"
    assert alpha.enable_api and alpha.enable_db
    table = alpha.tables.get(name="source")
    assert table.db_table == "alpha_source_v1"
    assert table.fields.get(name="target").auth == "OPENBAAR"
    nested = alpha.tables.get(name="source_nested_items")
    assert nested.db_table == "alpha_source_nested_items_v1"
    assert nested.fields.get(name="parent").auth == "OPENBAAR"
    graph = DatabaseGraphRepository().materialize()
    dataset = graph.get_dataset("alpha")
    assert dataset.publisher is graph.publishers["agency"]
    assert dataset.scopes == frozenset({graph.scopes["PUBLIC"]})
    source = dataset.get_table_by_id("source")
    assert source.get_field_by_id("target").related_table is graph.get_dataset("beta").tables[0]
    assert set(graph.datasets) == {"alpha", "beta", "unused"}
    assert not set(connection.introspection.table_names()) & {
        "alpha_source_v1",
        "alpha_source_nested_items_v1",
        "beta_places_v1",
        "unused_unreferenced_v1",
    }


@pytest.mark.django_db
def test_metadata_reimport_refreshes_snapshot_and_leaves_legacy_backup_untouched(
    metadata_repository, capsys
):
    root = metadata_repository
    source = root / "datasets" / "alpha" / "dataset.json"
    data = json.loads(source.read_text())
    data["metadata"] = {"feature": False, "limit": 1}
    _write_json(source, data)
    call_command("import_schemas", root, migrate_tables=False, create_tables=False)
    row = models.Dataset.objects.get(name="alpha")
    before = json.dumps(json.loads(row.graph_snapshot), indent=2)
    models.Dataset.objects.filter(pk=row.pk).update(
        graph_snapshot=before, schema_data="untouched upgrade backup"
    )
    capsys.readouterr()

    call_command("import_schemas", root, migrate_tables=False, create_tables=False)

    row.refresh_from_db()
    assert "Updated alpha" in capsys.readouterr().out
    assert row.graph_snapshot != before
    assert json.loads(row.graph_snapshot)["dataset"]["metadata"] == {"feature": False, "limit": 1}
    assert row.schema_data == "untouched upgrade backup"


@pytest.mark.django_db
def test_metadata_import_selection_changes_and_sidecars(metadata_repository, capsys):
    root = metadata_repository
    alpha_path = root / "datasets" / "alpha" / "dataset.json"
    beta_path = root / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    beta["versions"]["v1"]["tables"][0]["schema"]["properties"]["back"] = {
        "type": "string",
        "relation": "alpha:source",
    }
    _write_json(beta_path, beta)
    sql_path = alpha_path.with_suffix(".sql")
    sql_path.write_text("SELECT 'sidecar, never execute';")

    call_command("import_schemas", root, migrate_tables=False, create_tables=False)
    assert set(models.Dataset.objects.values_list("name", flat=True)) == {
        "alpha",
        "beta",
        "unused",
    }
    alpha = models.Dataset.objects.get(name="alpha")
    assert alpha.path == "alpha"
    assert alpha.view_data == "SELECT 'sidecar, never execute';"
    models.Dataset.objects.filter(pk=alpha.pk).update(enable_db=False, enable_api=False)
    alpha.tables.filter(name="source").update(enable_geosearch=False)
    sql_path.write_text("SELECT 'refreshed sidecar';")
    capsys.readouterr()

    call_command("import_schemas", root, migrate_tables=False)
    alpha.refresh_from_db()
    assert "Updated alpha" in capsys.readouterr().out
    assert alpha.enable_api and not alpha.enable_db
    assert alpha.tables.get(name="source").enable_geosearch
    assert alpha.view_data == "SELECT 'refreshed sidecar';"

    changed = json.loads(alpha_path.read_text())
    changed["title"] = "New catalog definition without physical deployment"
    changed["versions"]["v1"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "integer"}
    _write_json(alpha_path, changed)
    call_command("import_schemas", root, migrate_tables=False)
    alpha.refresh_from_db()
    assert (
        DatabaseGraphRepository().materialize().get_dataset("alpha").title
        == "New catalog definition without physical deployment"
    )
    assert alpha.enable_api and not alpha.enable_db
    assert alpha.tables.get(name="source").fields.filter(name="extra").exists()
    assert alpha.view_data == "SELECT 'refreshed sidecar';"
    assert models.Dataset.objects.count() == 3


@pytest.mark.django_db
@pytest.mark.parametrize("create_views", [False, True])
def test_local_schema_url_requires_positional_repository_directory(
    metadata_repository, create_views
):
    with pytest.raises(ValueError, match="use the positional schema argument"):
        call_command(
            "import_schemas",
            schema_url=str(metadata_repository),
            migrate_tables=False,
            create_views=create_views,
        )


@pytest.mark.django_db
@pytest.mark.parametrize("failure", ["source", "layout", "sidecar"])
def test_metadata_preparation_fails_before_catalog_mutation(metadata_repository, failure):
    root = metadata_repository
    call_command("import_schemas", root, migrate_tables=False)
    deleted = timezone.now()
    models.Dataset.objects.filter(name="alpha").update(delete_date=deleted)
    before = list(models.Dataset.objects.values())
    alpha_path = root / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha["title"] = "Would be written before beta in a partial plan"
    _write_json(alpha_path, alpha)
    if failure == "source":
        path = root / "datasets" / "unused" / "dataset.json"
        data = json.loads(path.read_text())
        data["versions"]["v1"]["tables"] = [{"$ref": "missing"}]
        _write_json(path, data)
        error = DatasetTableNotFound
    elif failure == "layout":
        path = root / "datasets" / "beta" / "dataset.json"
        data = json.loads(path.read_text())
        data["versions"]["v2"] = json.loads(json.dumps(data["versions"]["v1"]))
        data["versions"]["v2"]["tables"][0]["version"] = "1.1.0"
        data["versions"]["v2"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "string"}
        _write_json(path, data)
        error = ValueError
    else:
        path = root / "datasets" / "beta" / "dataset.json"
        data = json.loads(path.read_text())
        data["title"] = "Read the changed dataset's sidecar before any writes"
        _write_json(path, data)
        (root / "datasets" / "beta" / "dataset.sql").mkdir()
        error = IsADirectoryError

    writes = []

    def observe_writes(execute, sql, params, many, context):
        if sql.split()[0] in {"INSERT", "UPDATE", "DELETE"}:
            writes.append(sql)
        return execute(sql, params, many, context)

    with connection.execute_wrapper(observe_writes), pytest.raises(error):
        call_command(
            "import_schemas",
            root,
            migrate_tables=False,
        )
    assert writes == []
    assert list(models.Dataset.objects.values()) == before


@pytest.mark.django_db
def test_full_metadata_import_soft_deletes_datasets_removed_from_source(metadata_repository):
    root = metadata_repository
    call_command("import_schemas", root, migrate_tables=False)

    alpha_path = root / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    properties = alpha["versions"]["v1"]["tables"][0]["schema"]["properties"]
    properties.pop("target")
    properties["nested_items"]["items"]["properties"].pop("nested_target")
    _write_json(alpha_path, alpha)
    (root / "datasets" / "beta" / "dataset.json").unlink()
    (root / "datasets" / "unused" / "dataset.json").unlink()

    call_command("import_schemas", root, migrate_tables=False)

    assert models.Dataset.objects.get(name="beta").delete_date is not None
    assert models.Dataset.objects.get(name="unused").delete_date is not None


@pytest.mark.django_db
def test_metadata_execution_error_rolls_back_reconciliation_and_metadata(metadata_repository):
    root = metadata_repository
    call_command("import_schemas", root, migrate_tables=False)
    models.Dataset.objects.filter(name="alpha").update(
        path="previous-alpha", delete_date=timezone.now()
    )
    models.Dataset.objects.filter(name="unused").update(path="alpha")
    before = list(models.Dataset.objects.values())
    with pytest.raises(IntegrityError):
        call_command(
            "import_schemas",
            root,
            migrate_tables=False,
        )
    assert list(models.Dataset.objects.values()) == before
    assert not models.DatasetTable.objects.filter(delete_date__isnull=False).exists()


@pytest.mark.django_db
def test_metadata_import_persists_catalog_projection(metadata_repository):
    root = metadata_repository
    path = root / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(path.read_text())
    source = alpha["versions"]["v1"]["tables"][0]
    source["schema"]["properties"]["id"]["shortname"] = "source_key"
    source["schema"]["properties"]["nested_items"]["auth"] = "PUBLIC"
    source["schema"]["properties"]["nested_items"]["items"]["properties"]["geometry"] = {
        "$ref": "https://geojson.org/schema/Point.json",
        "shortname": "geom",
    }
    source["schema"]["properties"]["label"] = {
        "type": "string",
        "shortname": "lbl",
        "auth": "PUBLIC",
    }
    source["schema"]["display"] = "label"
    source["auth"] = "PUBLIC"
    alpha["versions"]["v2"] = json.loads(json.dumps(alpha["versions"]["v1"]))
    alpha["versions"]["v2"]["enableAPI"] = False
    alpha["defaultVersion"] = "v2"
    _write_json(path, alpha)

    call_command("import_schemas", root, migrate_tables=False)

    dataset = models.Dataset.objects.get(name="alpha")
    assert dataset.path == "alpha"
    assert dataset.auth == "PUBLIC"
    assert dataset.default_version == "v2"
    assert dataset.enable_api and dataset.enable_db

    table = dataset.tables.get(name="source")
    assert table.db_table == "alpha_source_v1"
    assert (table.version, table.auth) == ("1.0.0", "PUBLIC")
    assert table.display_field == "lbl"
    assert table.id_field == "id"
    assert (table.geometry_field, table.geometry_field_type) == (None, None)
    assert not table.is_temporal
    assert table.enable_geosearch
    assert list(table.dataset_versions.order_by("version").values_list("version", flat=True)) == [
        "v1",
        "v2",
    ]
    assert dict(table.fields.values_list("name", "auth")) == {
        "id": "OPENBAAR",
        "target": "OPENBAAR",
        "nested_items": "PUBLIC",
        "label": "PUBLIC",
    }

    nested = dataset.tables.get(name="source_nested_items")
    assert nested.db_table == "alpha_source_nested_items_v1"
    assert (nested.version, nested.auth) == ("1.0.0", "PUBLIC")
    assert nested.display_field is None
    assert (nested.geometry_field, nested.geometry_field_type) == ("geom", "Point")
    assert nested.id_field == "id"
    assert not nested.is_temporal
    assert nested.enable_geosearch
    assert nested.fields.get(name="geometry").auth == "OPENBAAR"


@pytest.mark.django_db
@pytest.mark.parametrize("main_geometry", [None, "centroid"])
def test_metadata_geometry_selection(metadata_repository, main_geometry):
    root = metadata_repository
    path = root / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(path.read_text())
    source = alpha["versions"]["v1"]["tables"][0]
    geometries = {
        "centroid": {"$ref": "https://geojson.org/schema/Point.json", "shortname": "center"},
        "geometry": {"$ref": "https://geojson.org/schema/Polygon.json", "shortname": "outline"},
    }
    source["schema"]["properties"].update(geometries)
    source["schema"]["properties"]["nested_items"]["items"]["properties"].update(geometries)
    if main_geometry is not None:
        source["schema"]["mainGeometry"] = main_geometry
    _write_json(path, alpha)

    call_command("import_schemas", root, migrate_tables=False)

    dataset = models.Dataset.objects.get(name="alpha")
    expected = ("center", "Point") if main_geometry else ("outline", "Polygon")
    table = dataset.tables.get(name="source")
    assert (table.geometry_field, table.geometry_field_type) == expected
    nested = dataset.tables.get(name="source_nested_items")
    assert (nested.geometry_field, nested.geometry_field_type) == ("outline", "Polygon")


@pytest.mark.django_db
def test_metadata_http_import_preserves_paths_and_separate_sql(metadata_repository, requests_mock):
    root = metadata_repository
    url = "https://schemas.example.test"
    requests_mock.get(
        f"{url}/datasets/index", json={"alpha": "nested/alpha", "beta": "beta", "unused": "unused"}
    )
    requests_mock.get(f"{url}/publishers/index", json=["agency"])
    requests_mock.get(
        f"{url}/publishers/agency",
        json=json.loads((root / "publishers" / "agency.json").read_text()),
    )
    requests_mock.get(f"{url}/scopes/index", json={"agency": ["public-access", "openbaar"]})
    for path in (root / "scopes").glob("*/*.json"):
        requests_mock.get(f"{url}/scopes/agency/{path.stem}", json=json.loads(path.read_text()))
    requests_mock.get(f"{url}/profiles/index", json={"team": ["reader", "unused"]})
    for path in (root / "profiles").glob("*.json"):
        requests_mock.get(f"{url}/profiles/team/{path.stem}", json=json.loads(path.read_text()))
    for dataset_id, relative_path in (
        ("alpha", "nested/alpha"),
        ("beta", "beta"),
        ("unused", "unused"),
    ):
        requests_mock.get(
            f"{url}/datasets/{relative_path}/dataset",
            json=json.loads((root / "datasets" / dataset_id / "dataset.json").read_text()),
        )
        requests_mock.get(f"{url}/datasets/{relative_path}/dataset.sql", status_code=404)
    requests_mock.get(f"{url}/datasets/nested/alpha/dataset.sql", text="SELECT 'not executed'")

    call_command("import_schemas", schema_url=f"{url}/datasets/", migrate_tables=False)

    alpha = models.Dataset.objects.get(name="alpha")
    assert alpha.path == "nested/alpha"
    assert alpha.view_data == "SELECT 'not executed'"
    assert not hasattr(DatabaseGraphRepository().materialize().get_dataset("alpha"), "view_data")
    assert models.Profile.objects.count() == 0


@pytest.mark.django_db
def test_import_schema(here, call_command):
    """Prove that dataset schema gets imported correctly"""
    hr_json_path = here / "files/datasets/hr.json"
    args = [hr_json_path]
    call_command("import_schemas", *args)
    assert set(models.Dataset.objects.values_list("name", flat=True)) == {
        "gebieden",
        "hr",
        "verblijfsobjecten",
    }
    assert models.Dataset.objects.filter(name="hr").exists()
    assert models.DatasetTable.objects.filter(dataset__name="hr").count() == 4
    assert models.DatasetTable.objects.filter(name="maatschappelijkeactiviteiten").count() == 1


@pytest.mark.django_db
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_twice(here, call_command, create_views):
    """Prove that importing a dataset schema twice does not fail"""
    verblijfsobjecten = here / "files/datasets/verblijfsobjecten.json"
    gebieden = here / "files/datasets/gebieden.json"
    hr_json_path = here / "files/datasets/hr.json"
    args = [hr_json_path, verblijfsobjecten, gebieden]
    call_command("import_schemas", *args, create_views=create_views)
    call_command("import_schemas", *args, create_views=create_views)
    assert models.Dataset.objects.count() == 3
    assert models.Dataset.objects.get(name="hr") is not None


@pytest.mark.django_db()
def test_import_schema_update_default_version(here, call_command):
    gebieden = here / "files/datasets/gebieden.json"
    bag = here / "files/datasets/bag_verblijfsobjecten.json"
    afval = here / "files/datasets/huishoudelijkafval/dataset.json"
    args = [gebieden, bag, afval]
    call_command("import_schemas", *args, create_tables=1)
    assert models.Dataset.objects.count() == 3
    assert (
        DatabaseGraphRepository().materialize().get_dataset("huishoudelijkafval").default_version
        == "v1"
    )

    afval_v2 = here / "files/datasets/huishoudelijkafval/dataset_v2.json"
    args = [gebieden, bag, afval_v2]
    # Changing the default version should not fail
    call_command("import_schemas", *args, create_tables=1)
    assert models.Dataset.objects.count() == 3
    assert (
        DatabaseGraphRepository().materialize().get_dataset("huishoudelijkafval").default_version
        == "v2"
    )


@pytest.mark.django_db()
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_update_runs_migrations(here, call_command, create_views):
    """Prove that importing a dataset schema twice does not fail"""
    verblijfsobjecten = here / "files/datasets/verblijfsobjecten.json"
    gebieden = here / "files/datasets/gebieden.json"
    hr_json_path = here / "files/datasets/hr.json"
    call_command(
        "import_schemas",
        gebieden,
        verblijfsobjecten,
        hr_json_path,
        create_tables=1,
        create_views=create_views,
    )
    activiteiten_table = models.DatasetTable.objects.get(name="maatschappelijkeactiviteiten")
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{activiteiten_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "activiteit_type" not in columns

    updated_hr_json_path = here / "files/datasets/hr_updated.json"
    call_command(
        "import_schemas",
        updated_hr_json_path,
        gebieden,
        verblijfsobjecten,
        verbosity=3,
        create_views=create_views,
    )
    activiteiten_table = models.DatasetTable.objects.get(name="maatschappelijkeactiviteiten")
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{activiteiten_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "activiteit_type" in columns


@pytest.mark.django_db()
def test_import_schema_update_add_relation_field_creates_db_column(here, call_command):
    original = here / "files/datasets/relationadd_original.json"
    call_command("import_schemas", original, create_tables=1)

    books_table = models.DatasetTable.objects.get(dataset__name="relationadd", name="books")
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{books_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "author_id" not in columns

    updated = here / "files/datasets/relationadd_updated.json"
    call_command("import_schemas", updated)

    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{books_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "author_id" in columns


@pytest.mark.django_db()
def test_import_schema_update_add_relation_to_other_dataset_creates_db_column(here, call_command):
    gebieden = here / "files/datasets/gebieden.json"
    original = here / "files/datasets/relationadd_original.json"
    call_command("import_schemas", gebieden, original, create_tables=1)

    books_table = models.DatasetTable.objects.get(dataset__name="relationadd", name="books")
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{books_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "location_id" not in columns

    updated = here / "files/datasets/relationadd_external.json"
    call_command("import_schemas", gebieden, updated)

    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{books_table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "location_id" in columns


@pytest.mark.django_db()
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_add_field_on_table_existing_in_multiple_versions_does_not_error(
    here,
    call_command,
    create_views,
):
    original = here / "files/datasets/multiversionadd_original.json"
    call_command("import_schemas", original, create_tables=1, create_views=create_views)

    tables = list(
        models.DatasetTable.objects.filter(dataset__name="multiversionadd", name="items")
    )
    assert len(tables) == 2
    tables_by_version = {"v1": None, "v2": None}
    for table in tables:
        if table.db_table.endswith("_v1"):
            tables_by_version["v1"] = table
        elif table.db_table.endswith("_v2"):
            tables_by_version["v2"] = table

    assert tables_by_version["v1"] is not None
    assert tables_by_version["v2"] is not None

    for table in (tables_by_version["v1"], tables_by_version["v2"]):
        with connection.cursor() as cursor:
            cursor.execute(f"""SELECT
                    column_name
                FROM
                    information_schema.columns
                WHERE
                    table_name = '{table.db_table}'
                """)
            columns = [col for row in cursor.fetchall() for col in row]
            assert "extra" not in columns

    updated = here / "files/datasets/multiversionadd_updated.json"
    call_command("import_schemas", updated, create_views=create_views)

    for table in (tables_by_version["v1"], tables_by_version["v2"]):
        with connection.cursor() as cursor:
            cursor.execute(f"""SELECT
                    column_name
                FROM
                    information_schema.columns
                WHERE
                    table_name = '{table.db_table}'
                """)
            columns = [col for row in cursor.fetchall() for col in row]
            assert "extra" in columns


@pytest.mark.django_db()
def test_import_schema_with_table_migrations(here, capsys, call_command):
    """Prove that importing a dataset schema with migrate tables runs migrations"""
    verblijfsobjecten = here / "files/datasets/verblijfsobjecten.json"
    gebieden = here / "files/datasets/gebieden.json"
    hr_json_path = here / "files/datasets/hr.json"
    call_command(
        "import_schemas",
        hr_json_path,
        gebieden,
        verblijfsobjecten,
        "--create-tables",
        "--migrate-tables",
    )
    updated_hr_json_path = here / "files/datasets/hr_updated.json"
    call_command(
        "import_schemas",
        updated_hr_json_path,
        gebieden,
        verblijfsobjecten,
        "--migrate-tables",
    )
    captured = capsys.readouterr()
    assert """* Processing table maatschappelijkeactiviteiten""" in captured.out


@pytest.mark.django_db()
def test_import_schema_with_no_table_migrations(metadata_repository, capsys):
    """The metadata-only rollout uses a complete, validated repository fixture."""
    root = metadata_repository
    call_command(
        "import_schemas",
        root,
        migrate_tables=False,
    )
    path = root / "datasets" / "alpha" / "dataset.json"
    updated = json.loads(path.read_text())
    updated["versions"]["v1"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "string"}
    _write_json(path, updated)
    call_command(
        "import_schemas",
        root,
        migrate_tables=False,
    )
    assert "* Processing table" not in capsys.readouterr().out
    assert (
        models.Dataset.objects.get(name="alpha")
        .tables.get(name="source")
        .fields.filter(name="extra")
        .exists()
    )


@pytest.mark.django_db()
def test_import_schema_does_not_alter_column(here, capsys, call_command):
    """Prove that ALTER COLUMN statements are filtered from generated SQL"""
    gebieden = here / "files/datasets/gebieden.json"
    call_command(
        "import_schemas",
        gebieden,
        create_tables=1,
    )
    updated_gebieden_json_path = here / "files/datasets/gebieden_updated_comment.json"
    call_command("import_schemas", updated_gebieden_json_path)
    captured = capsys.readouterr()
    assert (
        """ALTER TABLE "gebieden_bouwblokken_v1" ALTER COLUMN "identificatie" TYPE varchar;"""
        not in captured.out
    )


@pytest.mark.django_db()
def test_import_schema_works_with_percentage_in_comment(here, capsys, call_command):
    """Prove that % signs are escaped in generated SQL"""
    gebieden = here / "files/datasets/gebieden.json"
    call_command(
        "import_schemas",
        gebieden,
        create_tables=1,
    )
    updated_gebieden_json_path = here / "files/datasets/gebieden_updated_comment.json"
    call_command("import_schemas", updated_gebieden_json_path)
    with connection.cursor() as cursor:
        cursor.execute("""SELECT
                column_name, col_description(format('%s.%s', table_schema, table_name)::regclass::oid, ordinal_position) AS column_comment
            FROM
                information_schema.columns
            WHERE
                table_name = 'gebieden_bouwblokken_v1'
            """)
        columns = [row for row in cursor.fetchall() if row[0] == "identificatie"]
        assert (
            "Unieke identificatie van het object. Gewijzigd voor db_comment met %." in columns[0]
        )


@pytest.mark.django_db
def test_import_schema_enables_and_disables_api_based_on_status(here, call_command):
    """Prove that the enable_api flag is set at schema import time based on
    the 'status' field of he dataset.
        woonplaatsen has status: niet_beschikbaar
        hr has status: bechikbaar
    """
    hr_json_path = here / "files/datasets/hr.json"
    woonplaatsen_json_path = here / "files/datasets/woonplaatsen.json"
    args = [hr_json_path, woonplaatsen_json_path]
    call_command("import_schemas", *args)
    assert set(models.Dataset.objects.values_list("name", flat=True)) == {
        "gebieden",
        "hr",
        "verblijfsobjecten",
        "woonplaatsen",
    }
    assert models.Dataset.objects.get(name="hr").enable_api is True
    assert models.Dataset.objects.get(name="woonplaatsen").enable_api is False


@pytest.mark.django_db
def test_import_schema_drops_experimental_table_with_breaking_change(here, call_command):
    original = here / "files/datasets/experimental/original.json"
    call_command("import_schemas", original, create_tables=1)

    assert models.Dataset.objects.count() == 1
    table = models.DatasetTable.objects.get(name="experimentaltable")
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "other" in columns

    updated = here / "files/datasets/experimental/removed_field.json"
    call_command("import_schemas", updated, create_tables=1)

    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = '{table.db_table}'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "other" not in columns


@pytest.mark.django_db
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_drops_experimental_table_with_breaking_change_no_create_tables(
    here, capsys, call_command, create_views
):
    original = here / "files/datasets/experimental/original.json"
    call_command("import_schemas", original, create_tables=1, create_views=create_views)
    assert models.Dataset.objects.count() == 1

    updated = here / "files/datasets/experimental/removed_field.json"
    call_command("import_schemas", updated, create_tables=False, create_views=create_views)
    captured = capsys.readouterr()
    assert """Not dropping table, as create_tables is set to false.""" in captured.out


@pytest.mark.django_db
def test_import_schema_drops_experimental_table_with_breaking_changes_in_table_with_new_version(
    here, capsys, call_command
):
    original = here / "files/datasets/statistieken/dataset.json"
    call_command("import_schemas", original, create_tables=1)
    assert models.Dataset.objects.count() == 1

    updated = here / "files/datasets/statistieken/dataset_updated.json"
    call_command("import_schemas", updated, create_tables=1, verbosity=3)
    captured = capsys.readouterr()
    assert (
        """Dropped table statistieken_kengetallen_v2 due to breaking changes while under development."""
        in captured.out
    )
    assert (
        """Dropped table statistieken_cijfers_v2 due to breaking changes while under development."""
        in captured.out
    )
    assert (
        """Dropped table statistieken_indicatoren_v2 due to breaking changes while under development."""
        in captured.out
    )


@pytest.mark.django_db
def test_import_schema_drops_experimental_table_with_changed_identifier(
    here, capsys, call_command
):
    original = here / "files/datasets/experimental/original.json"
    call_command("import_schemas", original, create_tables=1)
    assert models.Dataset.objects.count() == 1

    updated = here / "files/datasets/experimental/changed_identifier.json"
    call_command("import_schemas", updated, create_tables=1, verbosity=3)
    captured = capsys.readouterr()
    assert """Identifier field would be changed from ['id'] to ['other'].""" in captured.out
    assert (
        """Dropped table experimental_experimentaltable_v1 due to breaking changes while under development."""
        in captured.out
    )


@pytest.mark.django_db
def test_import_schema_drops_experimental_table_with_changed_required_fields(
    here, capsys, call_command
):
    original = here / "files/datasets/experimental/original.json"
    call_command("import_schemas", original, create_tables=1)
    assert models.Dataset.objects.count() == 1
    updated = here / "files/datasets/experimental/changed_required_fields.json"
    call_command("import_schemas", updated, create_tables=1, verbosity=3)
    captured = capsys.readouterr()
    assert "Required fields would be changed" in captured.out
    assert "'new_field'" in captured.out
    assert (
        """Dropped table experimental_experimentaltable_v1 due to breaking changes while under development."""
        in captured.out
    )


@pytest.mark.django_db
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_updates_experimental_table_with_non_breaking_change(
    here, call_command, create_views
):
    original = here / "files/datasets/experimental/original.json"
    call_command("import_schemas", original, create_tables=1, create_views=create_views)
    assert models.Dataset.objects.count() == 1

    updated = here / "files/datasets/experimental/new_field.json"
    call_command("import_schemas", updated, create_tables=1, create_views=create_views)

    with connection.cursor() as cursor:
        cursor.execute("""SELECT
                column_name
            FROM
                information_schema.columns
            WHERE
                table_name = 'experimental_experimentaltable_v1'
            """)
        columns = [col for row in cursor.fetchall() for col in row]
        assert "another" in columns


@pytest.mark.django_db
@pytest.mark.parametrize("create_views", [False, True])
def test_import_schema_drop_experimental_table_with_m2m_also_drops_through_table(
    here, capsys, call_command, create_views
):
    original = here / "files/datasets/experimental/original_m2m.json"
    call_command("import_schemas", original, create_tables=1, create_views=create_views)
    assert models.Dataset.objects.count() == 1

    # There's a through table
    with connection.cursor() as cursor:
        cursor.execute("""SELECT table_name FROM information_schema.tables""")
        tables = [col for row in cursor.fetchall() for col in row]
        assert "experimental_experimentaltable_ligt_in_other_table_v1" in tables

    updated = here / "files/datasets/experimental/removed_field_m2m.json"
    call_command("import_schemas", updated, create_tables=1, create_views=create_views)

    # Through table has been deleted
    with connection.cursor() as cursor:
        cursor.execute("""SELECT table_name FROM information_schema.tables""")
        tables = [col for row in cursor.fetchall() for col in row]
        assert "experimental_experimentaltable_ligt_in_other_table_v1" not in tables


@pytest.mark.django_db
def test_missing_datasets_if_match(
    gebieden_dataset,
    verblijfsobjecten_dataset,
    verblijfsobjecten_schema,
    gebieden_schema,
):
    """Prove that missing_datasets is empty when datasets match"""
    command = Command()

    current = {
        "verblijfsobjecten": verblijfsobjecten_dataset,
        "gebieden": gebieden_dataset,
    }
    updated = {
        "verblijfsobjecten": verblijfsobjecten_schema,
        "gebieden": gebieden_schema,
    }

    missing_datasets = command.get_missing_datasets(current, updated)

    assert missing_datasets == []


@pytest.mark.django_db
def test_missing_datasets(
    gebieden_dataset,
    verblijfsobjecten_dataset,
    hr_dataset,
    verblijfsobjecten_schema,
    gebieden_schema,
):
    """Prove that missing_datasets returns the correct dataset"""
    command = Command()

    current = {
        "verblijfsobjecten": verblijfsobjecten_dataset,
        "gebieden": gebieden_dataset,
        "hr": hr_dataset,
    }
    updated = {
        "verblijfsobjecten": verblijfsobjecten_schema,
        "gebieden": gebieden_schema,
    }

    missing_datasets = command.get_missing_datasets(current, updated)

    assert missing_datasets == [hr_dataset]


@pytest.mark.django_db
def test_missing_datasets_import(metadata_repository, capsys):
    """Prove that missing datasets get deleted by import_schemas command"""

    root = metadata_repository
    call_command("import_schemas", root)
    (root / "datasets" / "unused" / "dataset.json").unlink()
    call_command("import_schemas", root)

    captured = capsys.readouterr()
    assert "Added delete date to dataset unused" in captured.out
    assert models.Dataset.objects.count() == 3
    assert models.Dataset.objects.filter(name="unused", delete_date__isnull=False).exists()


@pytest.mark.django_db
def test_delete_date_back_to_null(metadata_repository, capsys):
    root = metadata_repository
    call_command("import_schemas", root)
    path = root / "datasets" / "unused" / "dataset.json"
    data = json.loads(path.read_text())
    path.unlink()
    call_command("import_schemas", root)
    assert models.DatasetTable.objects.get(db_table="unused_unreferenced_v1").delete_date
    assert models.Dataset.objects.get(name="unused").delete_date

    # Restoration itself is not database convergence; select a new table for creation.
    table = json.loads(json.dumps(data["versions"]["v1"]["tables"][0]))
    table["id"] = "additional"
    data["versions"]["v1"]["tables"].append(table)
    _write_json(path, data)
    call_command("import_schemas", root, create_tables=True)

    assert models.Dataset.objects.get(name="unused").delete_date is None
    assert models.DatasetTable.objects.get(db_table="unused_unreferenced_v1").delete_date is None
    assert (
        "Setting delete date for recreated dataset unused back to NULL" in capsys.readouterr().out
    )


@pytest.mark.django_db
def test_view_enabled_import_reconciles_missing_and_restored_datasets(
    metadata_repository, capsys
):
    call_command("import_schemas", metadata_repository, create_views=True, migrate_tables=False)
    models.Dataset.objects.filter(name="alpha").update(delete_date=timezone.now())
    (metadata_repository / "datasets" / "unused" / "dataset.json").unlink()
    capsys.readouterr()

    call_command("import_schemas", metadata_repository, create_views=True, migrate_tables=False)

    assert models.Dataset.objects.get(name="alpha").delete_date is None
    assert models.Dataset.objects.get(name="unused").delete_date is not None
    output = capsys.readouterr().out
    assert "Setting delete date for recreated dataset alpha back to NULL" in output
    assert "Missing dataset: unused" in output


@pytest.mark.parametrize("source", ["missing", "file", "directory_without_datasets"])
def test_import_rejects_invalid_repository_directory(tmp_path, source):
    path = tmp_path / source
    if source == "file":
        path.write_text("{}")
    elif source == "directory_without_datasets":
        path.mkdir()

    with pytest.raises(ValueError, match="Expected a schema repository directory"):
        call_command("import_schemas", path)
