import json
from functools import partial
from io import StringIO
from pathlib import Path

import pytest
from django.core.management import CommandError
from django.core.management import call_command as django_call_command
from django.db import DatabaseError, IntegrityError, ProgrammingError, connection, transaction
from django.utils import timezone

from schematools.contrib.django import metadata
from schematools.contrib.django.factories import remove_dynamic_models
from schematools.contrib.django.management.commands import create_tables, migration_helpers
from schematools.contrib.django.models import Dataset
from schematools.contrib.django.projections import GraphModelFactory
from schematools.db.layout import plan_layout
from schematools.domain.graph import DatabaseGraphRepository
from schematools.domain.graph.changes import compare_graphs
from schematools.domain.graph.objects import Dataset as GraphDataset
from schematools.domain.graph.objects import DatasetVersion as GraphDatasetVersion
from schematools.domain.graph.objects import Field as GraphField
from schematools.domain.graph.objects import (
    FieldItems,
    Graph,
)
from schematools.domain.graph.objects import Table as GraphTable
from schematools.loaders import CachedSchemaLoader
from tests.test_graph_repository import _dataset, _repository, _table, _write_json

pytestmark = pytest.mark.django_db


def call_command(name, *args, **options):
    """Translate changed-schema fixtures into complete repository imports."""
    if name != "import_schemas" or not args:
        return django_call_command(name, *args, **options)

    roots = []
    for source in args:
        path = Path(source).resolve()
        if path.is_file():
            datasets = next(parent for parent in path.parents if parent.name == "datasets")
            path = datasets.parent
        if path not in roots:
            roots.append(path)
    return django_call_command(name, *roots, **options)


@pytest.fixture
def repository(tmp_path):
    _repository(tmp_path)
    for kind in ("publisher", "scope"):
        call_command(f"import_{kind}s", schema_url=tmp_path)
    yield tmp_path
    remove_dynamic_models()


@pytest.fixture(params=["graph", "legacy"])
def create_catalog_tables(repository, request):
    legacy = request.param == "legacy"
    call_command("import_schemas", repository, migrate_tables=False, create_views=legacy)
    command = create_tables.Command(stdout=StringIO(), stderr=StringIO())
    if legacy:
        return command, partial(create_tables.create_legacy_tables, command, Dataset.objects.all())

    graph = DatabaseGraphRepository().materialize()
    plan = metadata.TablePlanner(None, metadata.TableOptions(migrate=False, create=True)).plan(
        plan_layout(graph),
        compare_graphs(None, graph, graph.datasets),
        {dataset_id: metadata.Deployment() for dataset_id in graph.datasets},
    )
    return command, partial(create_tables.create_tables, command, [plan])


def _change(root, update):
    path = root / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    update(data["versions"]["v1"]["tables"][0])
    _write_json(path, data)
    return path


def _columns(name="alpha_source_v1"):
    with connection.cursor() as cursor:
        return {
            column.name for column in connection.introspection.get_table_description(cursor, name)
        }


@pytest.mark.parametrize("migrate", [False, True])
@pytest.mark.parametrize("create", [False, True])
def test_real_import_option_matrix(repository, migrate, create, monkeypatch):
    call_command("import_schemas", repository, create_tables=True)
    path = _change(
        repository,
        lambda table: table["schema"]["properties"].update(extra={"type": "integer"}),
    )

    def no_legacy(*args, **kwargs):
        pytest.fail("The migrated flow must not load legacy schema wrappers.")

    monkeypatch.setattr(CachedSchemaLoader, "get_dataset", no_legacy)

    call_command("import_schemas", path, migrate_tables=migrate, create_tables=create)

    assert ("extra" in _columns()) is migrate
    assert (
        Dataset.objects.get(name="alpha")
        .tables.get(name="source")
        .fields.filter(name="extra")
        .exists()
    )
    assert all(row.graph_snapshot for row in Dataset.objects.all())


def test_repository_import_creates_all_dataset_tables(repository):
    path = repository / "datasets" / "alpha" / "dataset.json"
    call_command("import_schemas", path, create_tables=True)
    assert set(Dataset.objects.values_list("name", flat=True)) == {"alpha", "beta", "unused"}
    names = connection.introspection.table_names()
    assert "alpha_source_v1" in names
    assert "alpha_source_nested_items_v1" in names
    assert "beta_places_v1" in names
    assert "unused_unreferenced_v1" in names


def test_unchanged_import_does_not_converge_missing_physical_tables(repository, capsys):
    call_command("import_schemas", repository, migrate_tables=False)
    capsys.readouterr()

    call_command("import_schemas", repository, create_tables=True)

    assert "alpha_source_v1" not in connection.introspection.table_names()
    assert "* Processing table" not in capsys.readouterr().out


@pytest.mark.parametrize("create", [False, True])
def test_reset_uses_previous_status_and_skips_drop_when_creation_disabled(repository, create):
    _change(repository, lambda table: table.update(status="under_development"))
    call_command("import_schemas", repository, create_tables=True)
    with connection.cursor() as cursor:
        cursor.execute("INSERT INTO alpha_source_v1 (id) VALUES ('old')")
    path = _change(
        repository,
        lambda table: (
            table.update(status="stable"),
            table["schema"]["properties"].pop("target"),
        ),
    )

    call_command("import_schemas", path, create_tables=create)

    assert ("target_id" in _columns()) is (not create)
    with connection.cursor() as cursor:
        cursor.execute("SELECT id FROM alpha_source_v1")
        assert cursor.fetchall() == ([] if create else [("old",)])
    assert "alpha_source_nested_items_v1" in connection.introspection.table_names()


def test_reset_drops_nested_projection_before_recreation(repository):
    _change(repository, lambda table: table.update(status="under_development"))
    call_command("import_schemas", repository, create_tables=True)
    path = _change(
        repository,
        lambda table: (
            table.update(status="stable"),
            table["schema"]["properties"]["nested_items"]["items"]["properties"].pop(
                "nested_target"
            ),
        ),
    )

    call_command("import_schemas", path, create_tables=True)

    assert "alpha_source_nested_items_v1" in connection.introspection.table_names()
    assert "nested_target_id" not in _columns("alpha_source_nested_items_v1")


def test_standalone_creation_uses_catalog_graph_and_preserves_constraints(repository, monkeypatch):
    call_command("import_schemas", repository, migrate_tables=False)

    def no_legacy(*args, **kwargs):
        pytest.fail("No loader I/O is allowed for projected table creation.")

    monkeypatch.setattr(CachedSchemaLoader, "get_dataset", no_legacy)

    call_command("create_tables", skip=["unused"])

    assert "alpha_source_v1" in connection.introspection.table_names()
    assert "unused_unreferenced_v1" not in connection.introspection.table_names()
    with pytest.raises(IntegrityError), transaction.atomic(), connection.cursor() as cursor:
        cursor.execute("INSERT INTO alpha_source_v1 (id) VALUES ('not/allowed')")
    graph = DatabaseGraphRepository().materialize()
    factory = GraphModelFactory(plan_layout(graph))
    state_model = factory.build_model(("alpha", "v1", "source"), managed=True, use_fk_fields=False)
    assert len(state_model._meta.constraints) == 1
    assert state_model._meta.constraints[0].name == "alpha_v1_source_v1_id_not_contains_slash"
    with connection.cursor() as cursor:
        constraints = connection.introspection.get_constraints(cursor, "alpha_source_v1")
    assert state_model._meta.constraints[0].name in constraints
    assert not any(item["foreign_key"] for item in constraints.values())
    assert not any(
        item["index"] and item["columns"] == ["target_id"] for item in constraints.values()
    )


def test_nested_projection_preserves_parent_prefixes(repository):
    dataset = GraphDataset("addresses")
    table = GraphTable("places", dataset=dataset)
    key = GraphField("id", table=table)
    items = GraphField(
        "items",
        table=table,
        type="array",
        items=FieldItems(type="object"),
    )
    home = GraphField("home", table=table, type="object", parent_field=items)
    home_street = GraphField("street", table=table, parent_field=home)
    home.subfields = (home_street,)
    work = GraphField("work", table=table, type="object", parent_field=items)
    work_street = GraphField("street", table=table, parent_field=work)
    work.subfields = (work_street,)
    items.subfields = (home, work)
    table.fields = (key, items)
    table.identifier_fields = (key,)
    dataset.versions = (GraphDatasetVersion("v1", (table,), dataset=dataset),)

    model = GraphModelFactory(plan_layout(Graph([dataset]))).build_model(
        ("addresses", "v1", "places_items")
    )

    assert {"home_street", "work_street"} <= {field.name for field in model._meta.fields}


def test_complete_plan_precedes_metadata_and_soft_deletion(repository):
    call_command("import_schemas", repository, create_tables=True)
    Dataset.objects.filter(name="alpha").update(delete_date=timezone.now())
    before = list(Dataset.objects.values())
    path = _change(repository, lambda table: table.update(shortname="source_items"))
    other_path = repository / "datasets" / "alphaSource" / "dataset.json"
    _write_json(
        other_path,
        _dataset("alphaSource", [_table("items", {})]),
    )
    writes = []

    def observe(execute, sql, params, many, context):
        if sql.split()[0] in {"INSERT", "UPDATE", "DELETE", "ALTER", "CREATE", "DROP"}:
            writes.append(sql)
        return execute(sql, params, many, context)

    with (
        connection.execute_wrapper(observe),
        pytest.raises(ValueError, match=r"public.alpha_source_items_v1.*alpha.*alphaSource"),
    ):
        call_command("import_schemas", path, other_path, create_tables=True)

    assert not writes
    assert list(Dataset.objects.values()) == before
    assert "alpha_source_items_v1" not in connection.introspection.table_names()


def test_global_metadata_migration_creation_order_and_error_rollback(repository, monkeypatch):
    call_command("import_schemas", repository, create_tables=True)
    before = list(Dataset.objects.values())
    path = _change(
        repository, lambda table: table["schema"]["properties"].update(extra={"type": "integer"})
    )
    beta_path = repository / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    beta["versions"]["v1"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "integer"}
    _write_json(beta_path, beta)
    phases = []
    persist = metadata.DatasetMetadata.persist
    execute = migration_helpers.execute_table_changes

    def write(prepared):
        phases.append("metadata")
        return persist(prepared)

    def migrate(command, plan):
        phases.append("migration")
        return execute(command, plan)

    def fail_creation(*args, **kwargs):
        phases.append("creation")
        raise IntegrityError("creation failed")

    monkeypatch.setattr(metadata.DatasetMetadata, "persist", write)
    monkeypatch.setattr(migration_helpers, "execute_table_changes", migrate)
    monkeypatch.setattr(create_tables, "create_tables", fail_creation)

    with pytest.raises(IntegrityError, match="creation failed"):
        call_command("import_schemas", path, beta_path, create_tables=True)

    assert phases == ["metadata", "metadata", "metadata", "migration", "creation"]
    assert list(Dataset.objects.values()) == before
    assert "extra" not in _columns()
    assert "extra" not in _columns("beta_places_v1")


@pytest.mark.parametrize("reset", [False, True])
def test_shared_table_changes_once_and_nested_changes_use_the_same_plan(repository, reset):
    path = repository / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    table = data["versions"]["v1"]["tables"][0]
    table["status"] = "under_development" if reset else "stable"
    table_path = path.parent / "tables" / "source" / "v1.0.0.json"
    _write_json(table_path, table)
    data["versions"]["v1"]["tables"] = [{"$ref": "tables/source/v1.0.0"}]
    data["versions"]["v2"] = json.loads(json.dumps(data["versions"]["v1"]))
    _write_json(path, data)
    call_command("import_schemas", repository, create_tables=True)
    properties = table["schema"]["properties"]
    properties["extra"] = {"type": "integer"}
    properties["nested_items"]["items"]["properties"]["description"] = {"type": "string"}
    if reset:
        properties.pop("target")
    _write_json(table_path, table)
    statements = []

    def observe(execute, sql, params, many, context):
        if any(operation in sql for operation in ("ALTER TABLE", "DROP TABLE", "CREATE TABLE")):
            statements.append(sql)
        return execute(sql, params, many, context)

    with connection.execute_wrapper(observe):
        call_command("import_schemas", path, create_tables=True)

    assert "extra" in _columns()
    assert "description" in _columns("alpha_source_nested_items_v1")
    if reset:
        for name in ("alpha_source_v1", "alpha_source_nested_items_v1"):
            assert sum(f'DROP TABLE IF EXISTS "public"."{name}"' in sql for sql in statements) == 1
            assert sum(f'CREATE TABLE "{name}"' in sql for sql in statements) == 1
    else:
        assert sum(sql.count('ADD COLUMN "extra"') for sql in statements) == 1


def test_new_table_major_preserves_shared_version_storage(repository):
    path = repository / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v2"] = json.loads(json.dumps(data["versions"]["v1"]))
    data["versions"]["v2"]["status"] = "under_development"
    _write_json(path, data)
    call_command("import_schemas", path, create_tables=True)

    with connection.cursor() as cursor:
        cursor.execute("INSERT INTO alpha_source_v1 (id) VALUES ('preserved')")
        cursor.execute(
            "INSERT INTO alpha_source_nested_items_v1 (parent_id) VALUES ('preserved')"
        )

    data["versions"]["v2"]["tables"][0]["version"] = "2.0.0"
    data["versions"]["v2"]["tables"][0]["status"] = "under_development"
    _write_json(path, data)
    call_command("import_schemas", path, create_tables=True)

    names = connection.introspection.table_names()
    assert "alpha_source_v1" in names
    assert "alpha_source_v2" in names
    assert "alpha_source_nested_items_v1" in names
    assert "alpha_source_nested_items_v2" in names
    with connection.cursor() as cursor:
        cursor.execute("SELECT id FROM alpha_source_v1")
        assert cursor.fetchall() == [("preserved",)]
        cursor.execute("SELECT id FROM alpha_source_v2")
        assert cursor.fetchall() == []
        cursor.execute("SELECT parent_id FROM alpha_source_nested_items_v1")
        assert cursor.fetchall() == [("preserved",)]
        cursor.execute("SELECT parent_id FROM alpha_source_nested_items_v2")
        assert cursor.fetchall() == []


def test_repository_import_migrates_all_changed_datasets(repository):
    call_command("import_schemas", repository, create_tables=True)
    _change(
        repository, lambda table: table["schema"]["properties"].update(extra={"type": "integer"})
    )
    beta_path = repository / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    beta["versions"]["v1"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "integer"}
    _write_json(beta_path, beta)

    call_command("import_schemas", repository, create_tables=True)

    assert "extra" in _columns()
    assert "extra" in _columns("beta_places_v1")


def test_catalog_is_baseline_not_proof_of_physical_presence(repository):
    call_command("import_schemas", repository, migrate_tables=False)
    before = Dataset.objects.get(name="alpha").graph_snapshot
    path = _change(
        repository, lambda table: table["schema"]["properties"].update(extra={"type": "integer"})
    )

    with pytest.raises(ProgrammingError, match="does not exist"):
        call_command("import_schemas", path, create_tables=True)

    assert Dataset.objects.get(name="alpha").graph_snapshot == before
    assert "alpha_source_v1" not in connection.introspection.table_names()


def test_creation_flags_router_managed_checks_and_already_exists_remain_execution_checks(
    repository,
    monkeypatch,
    capsys,
):
    call_command("import_schemas", repository, migrate_tables=False)
    Dataset.objects.filter(name="unused").update(enable_db=False)
    monkeypatch.setattr(create_tables.router, "allow_migrate_model", lambda alias, model: False)
    call_command("create_tables")
    assert "Skipping externally managed table" in capsys.readouterr().out
    assert "alpha_source_v1" not in connection.introspection.table_names()
    monkeypatch.setattr(create_tables.router, "allow_migrate_model", lambda alias, model: True)
    graph = DatabaseGraphRepository().materialize()
    planner = metadata.TablePlanner(None, metadata.TableOptions(migrate=False, create=True))
    plan = planner.plan(
        plan_layout(graph),
        compare_graphs(None, graph, ["alpha"]),
        {"alpha": metadata.Deployment()},
    )
    command = create_tables.Command()
    create_tables.create_tables(command, [plan], allow_unmanaged=False)
    assert "Skipping non-managed model" in capsys.readouterr().err
    call_command("create_tables")
    call_command("create_tables")
    assert "already exists" in capsys.readouterr().err
    assert "unused_unreferenced_v1" not in connection.introspection.table_names()


def test_disabled_creation_does_not_disable_migration_phase(repository):
    call_command("import_schemas", repository, create_tables=True)
    Dataset.objects.filter(name="alpha").update(enable_db=False)
    path = _change(
        repository, lambda table: table["schema"]["properties"].update(extra={"type": "integer"})
    )

    call_command("import_schemas", path, create_tables=True)

    assert "extra" in _columns()


def test_new_catalog_contract_is_required_without_legacy_fallback(repository):
    call_command("import_schemas", repository, migrate_tables=False)
    Dataset.objects.filter(name="alpha").update(graph_snapshot=None, schema_data="legacy backup")
    before = list(Dataset.objects.values())
    with pytest.raises(ValueError, match="Missing dataset snapshot"):
        call_command("import_schemas", repository, create_tables=True)
    assert list(Dataset.objects.values()) == before


def test_removing_version_keeps_shared_table_data_and_deployed_check_consistent(repository):
    path = repository / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v2"] = json.loads(json.dumps(data["versions"]["v1"]))
    data["versions"]["v2"]["tables"][0]["version"] = "1.1.0"
    _write_json(path, data)
    call_command("import_schemas", repository, create_tables=True)
    with connection.cursor() as cursor:
        cursor.execute("INSERT INTO alpha_source_v1 (id) VALUES ('preserved')")
    data["versions"].pop("v1")
    data["defaultVersion"] = "v2"
    data["versions"]["v2"]["tables"][0]["schema"]["properties"]["extra"] = {"type": "integer"}
    _write_json(path, data)

    call_command("import_schemas", path, create_tables=True)

    assert "extra" in _columns()
    with connection.cursor() as cursor:
        cursor.execute("SELECT id FROM alpha_source_v1")
        assert cursor.fetchall() == [("preserved",)]
        constraints = connection.introspection.get_constraints(cursor, "alpha_source_v1")
    slash = [name for name in constraints if name.endswith("_not_contains_slash")]
    assert slash == ["alpha_v2_source_v1_id_not_contains_slash"]


def test_reset_does_not_move_creation_eligibility_into_preflight(repository, monkeypatch):
    _change(repository, lambda table: table.update(status="under_development"))
    call_command("import_schemas", repository, create_tables=True)
    Dataset.objects.filter(name="alpha").update(enable_db=False)
    path = _change(repository, lambda table: table["schema"]["properties"].pop("target"))
    monkeypatch.setattr(create_tables.router, "allow_migrate_model", lambda alias, model: False)

    call_command("import_schemas", path, create_tables=True)

    assert "alpha_source_v1" not in connection.introspection.table_names()
    assert "alpha_source_nested_items_v1" not in connection.introspection.table_names()


def test_table_creation_skips_view_targets(repository, capsys):
    _change(repository, lambda table: table.update(derivedFrom=["beta:places"]))

    call_command("import_schemas", repository, create_tables=True)

    assert "Skipping view: alpha_source_v1" in capsys.readouterr().out
    assert "alpha_source_v1" not in connection.introspection.table_names()
    assert "beta_places_v1" in connection.introspection.table_names()


@pytest.mark.parametrize("error", [DatabaseError, ValueError])
def test_table_creation_reports_errors_after_attempting_other_tables(
    create_catalog_tables, monkeypatch, error
):
    command, create = create_catalog_tables
    create_model = connection.SchemaEditorClass.create_model

    def fail_source(editor, model):
        if model._meta.db_table == "alpha_source_v1":
            raise error("source creation failed")
        return create_model(editor, model)

    monkeypatch.setattr(connection.SchemaEditorClass, "create_model", fail_source)

    with pytest.raises(CommandError, match="Not all tables could be created"):
        create(allow_unmanaged=True)

    assert (
        "Cannot create table alpha_source_v1: source creation failed" in command.stderr.getvalue()
    )
    names = connection.introspection.table_names()
    assert "alpha_source_v1" not in names
    assert "beta_places_v1" in names
    assert "unused_unreferenced_v1" in names


def test_table_creation_restores_only_successfully_recreated_tables(create_catalog_tables):
    command, create = create_catalog_tables
    create(allow_unmanaged=True)
    deleted = timezone.now()
    Dataset.objects.get(name="alpha").tables.filter(name="source").update(delete_date=deleted)
    Dataset.objects.get(name="beta").tables.update(delete_date=deleted)
    migration_helpers.drop_table("alpha_source_v1")

    create(allow_unmanaged=True)

    assert Dataset.objects.get(name="alpha").tables.get(name="source").delete_date is None
    assert Dataset.objects.get(name="beta").tables.get(name="places").delete_date == deleted
    assert "alpha_source_v1" in connection.introspection.table_names()
    assert "recreated tables alpha_source_v1 back to NULL" in command.stdout.getvalue()
    assert "already exists" in command.stderr.getvalue()
