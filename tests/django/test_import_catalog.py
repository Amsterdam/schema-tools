import json

import pytest
from django.core.management import call_command
from django.db import connection

from schematools.contrib.django.models import Dataset, Profile, Publisher, Scope
from schematools.db.catalog import project_graph
from schematools.domain.graph import DatabaseGraphRepository, JsonGraphRepository
from schematools.exceptions import DatasetTableNotFound
from tests.test_graph_repository import _repository, _write_json

pytestmark = pytest.mark.django_db

KINDS = [
    ("publisher", Publisher, "publishers/agency.json", "agency"),
    ("scope", Scope, "scopes/agency/public-access.json", "PUBLIC"),
    ("profile", Profile, "profiles/reader.json", "reader"),
]


@pytest.mark.parametrize(("kind", "model", "relative", "authored_id"), KINDS)
def test_selected_catalog_writer_updates_only_its_new_contract(
    tmp_path, capsys, kind, model, relative, authored_id
):
    _repository(tmp_path)
    path = tmp_path / relative
    expected = project_graph(JsonGraphRepository(tmp_path).materialize())
    records = {
        "publisher": expected.publishers,
        "scope": expected.scopes,
        "profile": expected.profiles,
    }[kind]

    call_command(f"import_{kind}s", path)

    row = model.objects.get()
    assert json.loads(row.graph_snapshot) == records[authored_id]
    assert set(json.loads(row.graph_snapshot)) == {kind}
    assert row.schema_data == ""
    assert Dataset.objects.count() == 0
    assert sum(other.objects.count() for other in (Publisher, Scope, Profile)) == 1
    model.objects.filter(pk=row.pk).update(schema_data="retained upgrade backup")
    capsys.readouterr()
    call_command(f"import_{kind}s", path)
    assert f"Imported {kind}s: 1" in capsys.readouterr().out
    data = json.loads(path.read_text())
    data["name"] = "Updated catalog name"
    _write_json(path, data)

    call_command(f"import_{kind}s", path)

    row.refresh_from_db()
    assert row.name == "Updated catalog name"
    assert row.schema_data == "retained upgrade backup"
    assert json.loads(row.graph_snapshot)[kind]["name"] == "Updated catalog name"


@pytest.mark.parametrize(("kind", "model", "relative", "authored_id"), KINDS)
def test_catalog_writers_report_retrieval_failures_before_writing(
    tmp_path, kind, model, relative, authored_id
):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v1"]["tables"] = [{"$ref": "missing"}]
    _write_json(path, data)

    with pytest.raises(DatasetTableNotFound, match="missing"):
        call_command(f"import_{kind}s", tmp_path / relative)

    assert sum(other.objects.count() for other in (Publisher, Scope, Profile, Dataset)) == 0


def test_all_catalog_commands_roundtrip_without_legacy_documents(tmp_path):
    _repository(tmp_path)
    expected = project_graph(JsonGraphRepository(tmp_path).materialize())

    for kind in ("publisher", "scope"):
        call_command(f"import_{kind}s", schema_url=tmp_path)
    call_command("import_schemas", tmp_path, migrate_tables=False, create_tables=False)
    call_command("import_profiles", schema_url=tmp_path)

    assert project_graph(DatabaseGraphRepository().materialize()) == expected
    for model in (Publisher, Scope, Profile, Dataset):
        assert not model.objects.exclude(schema_data="").exists()


@pytest.mark.parametrize(
    "stored",
    [None, "not-json", "{}", '{"formatVersion":1,"dataset":{},"tables":{}}'],
)
def test_imports_replace_unreleased_snapshots_from_source(tmp_path, capsys, stored):
    _repository(tmp_path)
    expected = project_graph(JsonGraphRepository(tmp_path).materialize())

    def import_all():
        for kind in ("publisher", "scope"):
            call_command(f"import_{kind}s", schema_url=tmp_path)
        call_command(
            "import_schemas", tmp_path, migrate_tables=False, create_tables=False
        )
        call_command("import_profiles", schema_url=tmp_path)

    import_all()
    for model in (Publisher, Scope, Dataset, Profile):
        model.objects.update(graph_snapshot=stored, schema_data="not a source for reconstruction")

    call_command(
        "import_schemas",
        tmp_path,
        migrate_tables=False,
        create_tables=False,
    )

    assert (
        json.loads(Dataset.objects.get(name="alpha").graph_snapshot) == expected.datasets["alpha"]
    )
    assert (
        json.loads(Dataset.objects.get(name="beta").graph_snapshot) == expected.datasets["beta"]
    )
    assert Publisher.objects.get().graph_snapshot == stored
    assert Profile.objects.filter(graph_snapshot=stored).count() == 2
    import_all()
    assert project_graph(DatabaseGraphRepository().materialize()) == expected

    writes = []

    def observe_writes(execute, sql, params, many, context):
        if sql.split()[0] in {"INSERT", "UPDATE", "DELETE"}:
            writes.append(sql)
        return execute(sql, params, many, context)

    capsys.readouterr()
    with connection.execute_wrapper(observe_writes):
        import_all()
    assert "Updated alpha" in capsys.readouterr().out
    for model in (Publisher, Scope, Dataset, Profile):
        table = connection.ops.quote_name(model._meta.db_table)
        snapshot_updates = [
            sql for sql in writes if sql.startswith(f"UPDATE {table} ") and "graph_snapshot" in sql
        ]
        assert len(snapshot_updates) == model.objects.count()
        assert not model.objects.exclude(schema_data="not a source for reconstruction").exists()


def test_catalog_reimport_rejects_collision_with_a_different_stored_identity(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "scopes" / "agency" / "public-access.json"
    call_command("import_scopes", path)
    before = Scope.objects.get().graph_snapshot
    data = json.loads(path.read_text())
    data["id"] = "public"
    _write_json(path, data)

    with pytest.raises(ValueError, match="collides.*PUBLIC"):
        call_command("import_scopes", path)

    assert Scope.objects.count() == 1
    assert Scope.objects.get().graph_snapshot == before


def test_catalog_reimport_keeps_existing_operational_key(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "scopes" / "agency" / "public-access.json"
    call_command("import_scopes", path)
    Scope.objects.update(id="existing-operational-key")
    data = json.loads(path.read_text())
    data["name"] = "Updated scope"
    _write_json(path, data)

    call_command("import_scopes", path)

    assert Scope.objects.count() == 1
    row = Scope.objects.get()
    assert row.pk == "existing-operational-key"
    assert json.loads(row.graph_snapshot)["scope"]["name"] == "Updated scope"


def test_catalog_http_writer_keeps_action_selection_explicit(tmp_path, requests_mock):
    _repository(tmp_path)
    url = "https://schemas.example.test"
    requests_mock.get(
        f"{url}/datasets/index", json={name: name for name in ("alpha", "beta", "unused")}
    )
    for name in ("alpha", "beta", "unused"):
        requests_mock.get(
            f"{url}/datasets/{name}/dataset",
            json=json.loads((tmp_path / "datasets" / name / "dataset.json").read_text()),
        )
    requests_mock.get(f"{url}/publishers/index", json=["agency"])
    requests_mock.get(
        f"{url}/publishers/agency",
        json=json.loads((tmp_path / "publishers" / "agency.json").read_text()),
    )
    requests_mock.get(f"{url}/scopes/index", json={"agency": ["public-access", "openbaar"]})
    for path in (tmp_path / "scopes" / "agency").glob("*.json"):
        requests_mock.get(f"{url}/scopes/agency/{path.stem}", json=json.loads(path.read_text()))
    requests_mock.get(f"{url}/profiles/index", json={"team": ["reader", "unused"]})
    for path in (tmp_path / "profiles").glob("*.json"):
        requests_mock.get(f"{url}/profiles/team/{path.stem}", json=json.loads(path.read_text()))

    call_command("import_publishers", schema_url=url)

    assert Publisher.objects.get().id == "agency"
    assert Scope.objects.count() == Profile.objects.count() == Dataset.objects.count() == 0
