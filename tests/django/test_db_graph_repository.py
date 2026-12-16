import json
from copy import deepcopy
from datetime import date

import pytest
from django.core.management import call_command
from django.db.models import Value
from django.db.models.functions import Concat

from schematools.contrib.django.models import Dataset, Profile, Publisher, Scope
from schematools.db.catalog import project_graph
from schematools.domain.graph import (
    DatabaseGraphRepository,
    GraphRepository,
    JsonGraphRepository,
)
from schematools.domain.graph.objects import PermissionLevel
from schematools.exceptions import (
    DatasetNotFound,
    DatasetTableNotFound,
    DuplicateProfileId,
    DuplicateScopeId,
    PublisherNotFound,
    ScopeNotFound,
)
from tests.test_graph_repository import _dataset, _repository, _table, _write_json

pytestmark = pytest.mark.django_db


def _persist_repository(root):
    catalog = project_graph(JsonGraphRepository(root).materialize())
    models = {"dataset": Dataset, "publisher": Publisher, "scope": Scope, "profile": Profile}
    for kind, record_id, record in catalog.records():
        body = record[kind]
        values = {
            "name": body.get("name") or record_id,
            "schema_data": "not a source document",
            "graph_snapshot": json.dumps(record),
        }
        if kind == "dataset":
            values.update(name=record_id, path=record_id)
        else:
            values["id"] = record_id
        if kind == "profile":
            values["scopes"] = json.dumps(body["scopes"])
        models[kind].objects.bulk_create([models[kind](**values)])
    return catalog


def test_complete_catalog_is_read_once_and_navigation_has_no_io(
    tmp_path, django_assert_num_queries
):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v1"]["tables"][0]["schema"]["properties"]["back"] = {
        "type": "string",
        "relation": "alpha:source",
    }
    data["versions"]["v2"] = deepcopy(data["versions"]["v1"])
    _write_json(path, data)
    _persist_repository(tmp_path)
    Dataset.objects.update(
        enable_api=False, enable_db=False, default_version="operational", view_data="SELECT 1"
    )
    repository: GraphRepository = DatabaseGraphRepository()

    with django_assert_num_queries(1):
        graph = repository.materialize()

    with django_assert_num_queries(0):
        dataset = graph.get_dataset("alpha")
        places = graph.get_dataset("beta").get_table_by_id("places")
        assert graph.get_dataset("beta").get_version("v2").tables[0] is places
        source = dataset.get_table_by_id("source")
        assert source.get_field_by_id("target").related_table is places
        assert places.get_field_by_id("back").related_table is source
        assert dataset.default_version == "v1"
        assert dataset.get_version("v1").enable_api
        assert dataset.publisher is graph.publishers["agency"]
        assert graph.scopes["PUBLIC"].owner is dataset.publisher
        assert next(iter(dataset.scopes)) is graph.scopes["PUBLIC"]
        assert graph.profiles["reader"].datasets["alpha"].target is dataset
        assert not hasattr(dataset, "loader")
        assert not hasattr(dataset, "view_data")
        assert repository.materialize() is graph


def test_failed_load_can_retry_and_clear_preserves_authored_order(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v1"]["tables"][0]["schema"]["properties"] = {
        "zFirst": {"type": "string"},
        "aSecond": {"type": "string"},
        "id": {"type": "string"},
    }
    data["versions"] = {"v2": deepcopy(data["versions"]["v1"]), **data["versions"]}
    _write_json(path, data)
    catalog = _persist_repository(tmp_path)
    broken = deepcopy(catalog.datasets["alpha"])
    target = next(field for field in broken["tables"][0]["fields"] if field["id"] == "target")
    target["relation"]["target"][1] = "missing"
    Dataset.objects.filter(name="alpha").update(graph_snapshot=json.dumps(broken))
    repository = DatabaseGraphRepository()
    with pytest.raises(DatasetTableNotFound, match="missing"):
        repository.materialize()
    Dataset.objects.filter(name="alpha").update(
        graph_snapshot=json.dumps(catalog.datasets["alpha"])
    )

    graph = repository.materialize()

    beta = graph.get_dataset("beta")
    assert [version.id for version in beta.versions] == ["v2", "v1"]
    assert [field.id for field in beta.tables[0].fields] == ["zFirst", "aSecond", "id"]
    changed = deepcopy(catalog.datasets["alpha"])
    changed["dataset"]["title"] = "New catalog"
    Dataset.objects.filter(name="alpha").update(graph_snapshot=json.dumps(changed))
    assert repository.materialize().get_dataset("alpha").title is None
    repository.clear()
    assert repository.materialize().get_dataset("alpha").title == "New catalog"
    assert graph.get_dataset("alpha").title is None


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        "not-json",
        "[]",
    ],
)
def test_invalid_snapshot_storage_is_reported_without_legacy_fallback(snapshot):
    row = Dataset.objects.bulk_create(
        [
            Dataset(
                name="alpha",
                path="alpha",
                schema_data=json.dumps(_dataset("alpha", [])),
                graph_snapshot=snapshot,
            )
        ]
    )[0]

    with pytest.raises(ValueError, match=f"dataset snapshot.*{row.pk}"):
        DatabaseGraphRepository().materialize()


@pytest.mark.parametrize(
    ("model", "kind", "authored_id", "error"),
    [
        (Dataset, "dataset", "alpha", ValueError),
        (Publisher, "publisher", "agency", ValueError),
        (Scope, "scope", "PUBLIC", DuplicateScopeId),
        (Profile, "profile", "reader", DuplicateProfileId),
    ],
)
def test_duplicate_authored_ids_are_not_hidden_by_database_keys(
    tmp_path, model, kind, authored_id, error
):
    _repository(tmp_path)
    catalog = project_graph(JsonGraphRepository(tmp_path).materialize())
    records = {
        "dataset": catalog.datasets,
        "publisher": catalog.publishers,
        "scope": catalog.scopes,
        "profile": catalog.profiles,
    }
    snapshot = records[kind][authored_id]
    for index in range(2):
        copy = deepcopy(snapshot)
        if kind == "scope" and index == 1:
            copy[kind]["id"] = authored_id.lower()
        values = {"name": str(index), "graph_snapshot": json.dumps(copy)}
        values["path" if kind == "dataset" else "id"] = str(index)
        model.objects.bulk_create([model(**values)])

    with pytest.raises(error, match="Duplicate"):
        DatabaseGraphRepository().materialize()


@pytest.mark.parametrize(
    ("missing_kind", "error"),
    [
        ("dataset", DatasetNotFound),
        ("table", DatasetTableNotFound),
        ("publisher", PublisherNotFound),
        ("scope", ScopeNotFound),
    ],
)
def test_missing_catalog_references_are_not_loaded_from_sources(
    tmp_path, requests_mock, missing_kind, error
):
    _repository(tmp_path)
    catalog = _persist_repository(tmp_path)
    if missing_kind == "dataset":
        Dataset.objects.filter(name="beta").delete()
    elif missing_kind == "table":
        snapshot = catalog.datasets["beta"]
        snapshot["tables"] = []
        snapshot["dataset"]["versions"][0]["tables"] = []
        Dataset.objects.filter(name="beta").update(graph_snapshot=json.dumps(snapshot))
    elif missing_kind == "publisher":
        Publisher.objects.all().delete()
    else:
        Scope.objects.filter(id="PUBLIC").delete()

    with pytest.raises(error):
        DatabaseGraphRepository().materialize()
    assert not requests_mock.called


@pytest.mark.parametrize("operation", ["soft-delete", "save", "deferred"])
def test_operational_writes_preserve_shared_table_snapshots(tmp_path, operation):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v2"] = deepcopy(data["versions"]["v1"])
    _write_json(path, data)
    _persist_repository(tmp_path)
    before = DatabaseGraphRepository().materialize().get_dataset("beta")
    if operation == "soft-delete":
        call_command("soft_delete_schemas", "beta")
    else:
        queryset = (
            Dataset.objects.defer("schema_data") if operation == "deferred" else Dataset.objects
        )
        row = queryset.get(name="beta")
        row.enable_db = False
        row.save()

    after = DatabaseGraphRepository().materialize().get_dataset("beta")

    assert after.title == before.title
    assert after.get_version("v1").tables[0] is after.get_version("v2").tables[0]


def test_snapshot_roundtrip_retains_json_semantics_and_canonical_references(
    tmp_path, django_assert_num_queries
):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha.update(
        title="Authored dataset",
        description="Catalog baseline, not deployed storage",
        crs="EPSG:28992",
        owner="City",
        creator="Data team",
        authorizationGrantor="Access team",
        dateCreated="2026-01-02T03:04:05Z",
        theme=["transport"],
        keywords=["roads"],
        license="public",
        contactPoint={"name": "Team", "email": "team@example.org"},
        metadata={"dataset": True},
    )
    version = alpha["versions"]["v1"]
    version.update(
        version="1.2.3",
        enableGeosearch=True,
        releaseDate="2026-01-02",
        endSupportDate="2027-01-02",
        metadata={"version": True},
        exports=[
            {
                "name": "source-export",
                "tables": ["source", "source_nested_items"],
                "scopes": ["PUBLIC"],
                "filetypes": ["csv"],
            }
        ],
    )
    source = version["tables"][0]
    source.update(
        shortname="src",
        description="Source table",
        status="under_development",
        zoom={"min": 4, "max": 20},
        metadata={"table": True},
        subresources={"alpha:children": "parent"},
        rowLevelAuth={
            "source": "isPublic",
            "targets": ["secret"],
            "authMap": {"true": ["OPENBAAR"], "false": ["PUBLIC"]},
        },
    )
    source["schema"].update(
        display="label",
        mainGeometry="destination",
        metadata={"schema": True},
    )
    source["schema"]["properties"].update(
        label={
            "type": "string",
            "enum": ["draft", "published"],
            "provenance": "source_name",
            "shortname": "lbl",
            "auth": {"$ref": "scopes/agency/public-access"},
            "filterAuth": "PUBLIC",
        },
        distance={
            "type": "number",
            "multipleOf": 0.1,
            "unit": {"type": "UCUM", "value": "m"},
            "faker": {"name": "random_int", "min": 1, "max": 10},
            "constraints": {"min": 0},
        },
        details={"type": "object", "properties": {"value": {"type": "integer"}}},
        destination={"type": "string", "relation": "alpha:destination"},
        isPublic={"type": "boolean"},
        secret={"type": "string"},
    )
    destination = _table(
        "destination", {"geometry": {"$ref": "https://geojson.org/schema/Point.json"}}
    )
    destination["schema"].update(
        mainGeometry="geometry",
        additionalRelations={
            "sources": {"table": "source", "field": "destination", "format": "embedded"}
        },
    )
    source["schema"]["properties"]["many"] = {
        "type": "array",
        "relation": "alpha:destination",
        "items": {"type": "string"},
    }
    children = _table("children", {"parent": {"type": "string", "relation": "alpha:source"}})
    version["tables"].extend([destination, children])
    _write_json(alpha_path, alpha)
    beta_path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    places = beta["versions"]["v1"]["tables"][0]
    places["schema"].update(identifier=["id", "sequence"])
    places["schema"]["properties"].update(
        sequence={"type": "integer"},
        start={"type": "string", "format": "date-time"},
        end={"type": "string", "format": "date-time"},
        back={"type": "string", "relation": "alpha:source"},
    )
    places["temporal"] = {
        "identifier": "sequence",
        "dimensions": {"valid": ["start", "end"]},
    }
    _write_json(tmp_path / "datasets" / "beta" / "places" / "v1.json", places)
    beta["versions"]["v1"]["tables"] = [{"$ref": "places/v1"}]
    beta["versions"]["v2"] = deepcopy(beta["versions"]["v1"])
    _write_json(beta_path, beta)
    profile_path = tmp_path / "profiles" / "reader.json"
    profile = json.loads(profile_path.read_text())
    profile["datasets"]["alpha"]["tables"]["source"] = {
        "fields": {"label": "letters:3"},
        "mandatoryFilterSets": [["id", "label"], ["id"]],
    }
    _write_json(profile_path, profile)
    _persist_repository(tmp_path)
    Dataset.objects.update(path=Concat("path", Value("/previous")))
    call_command(
        "import_schemas",
        "--schema-url",
        str(tmp_path),
        "--no-migrate-tables",
        "--no-create-tables",
    )

    json_graph = JsonGraphRepository(tmp_path).materialize()
    graph = DatabaseGraphRepository().materialize()

    with django_assert_num_queries(0):
        for actual in (json_graph, graph):
            assert set(actual.datasets) == {"alpha", "beta", "unused"}
            assert set(actual.profiles) == {"reader", "unused"}
            dataset = actual.get_dataset("alpha")
            version = dataset.get_version("v1")
            source = dataset.get_table_by_id("source")
            places = actual.get_dataset("beta").get_table_by_id("places")
            destination = dataset.get_table_by_id("destination")
            label = source.get_field_by_id("label")
            assert dataset.title == "Authored dataset"
            assert dataset.owner == "City"
            assert dataset.creator == "Data team"
            assert dataset.authorization_grantor == "Access team"
            assert dataset.date_created is not None
            assert dataset.date_created.isoformat() == "2026-01-02T03:04:05+00:00"
            assert dataset.theme == ("transport",)
            assert dataset.keywords == ("roads",)
            assert dataset.license == "public"
            assert dataset.contact_point is not None
            assert dataset.contact_point.email == "team@example.org"
            assert dataset.metadata == {"dataset": True}
            assert version.semantic_version is not None
            assert version.semantic_version.minor == 2
            assert version.enable_geosearch
            assert version.release_date == date(2026, 1, 2)
            assert version.end_support_date == date(2027, 1, 2)
            assert version.metadata == {"version": True}
            assert source.metadata == {"table": True}
            assert source.schema_metadata == {"schema": True}
            assert source.shortname == "src"
            assert source.status.value == "under_development"
            assert (source.min_zoom, source.max_zoom) == (4, 20)
            assert source.identifier_fields == (source.get_field_by_id("id"),)
            assert source.display_field is label
            assert label.enum == ("draft", "published")
            assert label.provenance == "source_name"
            assert label.shortname == "lbl"
            assert next(iter(label.scopes)) is actual.scopes["PUBLIC"]
            assert next(iter(label.filter_scopes)) is actual.scopes["PUBLIC"]
            distance = source.get_field_by_id("distance")
            assert distance.multipleof == 0.1
            assert distance.unit == "m"
            assert distance.faker is not None
            assert distance.faker.name == "random_int"
            assert distance.faker.properties == {"min": 1, "max": 10}
            assert distance.constraints == {"min": 0}
            details = source.get_field_by_id("details")
            assert details.subfields[0].parent_field is details
            assert details.subfields[0].table is source
            assert source.get_field_by_id("target").related_table is places
            assert source.get_field_by_id("target").is_loose_relation
            assert source.get_field_by_id("target").related_fields == (places.fields[0],)
            assert places.temporal is not None
            assert places.temporal.identifier_field is places.get_field_by_id("sequence")
            assert places.temporal.dimensions["valid"].start is places.get_field_by_id("start")
            assert places.identifier == ["id", "sequence"]
            assert actual.get_dataset("beta").get_version("v2").tables[0] is places
            assert places.get_field_by_id("back").related_table is source
            nested = source.get_field_by_id("nested_items").subfields[0]
            assert nested.related_table is places
            many = source.get_field_by_id("many").nm_relation
            assert many is not None
            assert many.target is destination
            reverse = destination.get_additional_relation_by_id("sources")
            assert source.get_field_by_id("destination").reverse_relation is reverse
            assert reverse.related_field is source.get_field_by_id("destination")
            assert source.related_main_geometry_field is destination.main_geometry_field
            assert destination.main_geometry_field is not None
            assert destination.main_geometry_field.srid == 28992
            child = dataset.get_table_by_id("children")
            assert source.subresources[0].table is child
            assert source.subresources[0].field is child.get_field_by_id("parent")
            assert source.rla is not None
            assert source.rla.source is source.get_field_by_id("isPublic")
            assert source.rla.targets == (source.get_field_by_id("secret"),)
            assert source.rla.auth_map[False] == frozenset({actual.scopes["PUBLIC"]})
            export = version.exports[0]
            assert export.version is version
            assert export.dataset is dataset
            assert export.table_ids == ("source", "source_nested_items")
            assert next(iter(export.scopes)) is actual.scopes["PUBLIC"]
            profile_table = actual.profiles["reader"].datasets["alpha"].tables["source"]
            assert profile_table.target is source
            assert profile_table.field_permissions[label].level is PermissionLevel.LETTERS
            assert profile_table.field_permissions[label].sub_value == "3"
            assert profile_table.mandatory_filtersets == (("id", "label"), ("id",))
