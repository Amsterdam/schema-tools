import json
from copy import deepcopy
from datetime import date

import pytest
from django.core.management import call_command
from django.db.models import Value
from django.db.models.functions import Concat

from schematools.contrib.django.models import Dataset, Profile, Publisher, Scope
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
from schematools.loaders import get_schema_loader
from tests.test_graph_repository import _dataset, _repository, _table, _write_json

pytestmark = pytest.mark.django_db


def _store_dataset(data, **options):
    if "graph_snapshot" in options:
        options["graph_snapshot"] = json.dumps(options["graph_snapshot"])
    return Dataset.objects.bulk_create(
        [
            Dataset(
                name=data["id"],
                path=data["id"],
                schema_data=json.dumps(data),
                **options,
            )
        ]
    )[0]


def test_materialize_reads_complete_catalog_without_physical_table_metadata(
    django_assert_num_queries,
):
    Publisher.objects.create(
        id="agency", name="Agency", schema_data='{"id": "agency", "name": "Agency"}'
    )
    Scope.objects.create(
        id="public",
        name="Public",
        schema_data='{"id": "PUBLIC", "owner": {"$ref": "publishers/agency"}}',
    )
    Scope.objects.create(id="openbaar", name="Public", schema_data='{"id": "OPENBAAR"}')
    _store_dataset(
        _dataset("alpha", [_table("source", {})], auth="PUBLIC"),
        enable_api=False,
        enable_db=False,
        default_version="not-the-authored-default",
        view_data="SELECT 'not graph state'",
    )
    Profile.objects.create(
        id="reader",
        name="Reader",
        scopes='["PUBLIC"]',
        schema_data=json.dumps(
            {
                "id": "reader",
                "scopes": ["PUBLIC"],
                "datasets": {"alpha": {"permissions": "read"}},
            }
        ),
    )
    repository: GraphRepository = DatabaseGraphRepository()

    graph = repository.materialize()

    with django_assert_num_queries(0):
        dataset = graph.get_dataset("alpha")
        table = dataset.get_table_by_id("source")
        assert dataset.default_version == "v1"
        assert dataset.get_version("v1").enable_api
        assert table.identifier_fields == (table.get_field_by_id("id"),)
        assert table.dataset is dataset
        assert dataset.publisher is graph.publishers["agency"]
        assert graph.scopes["PUBLIC"].owner is dataset.publisher
        assert next(iter(dataset.scopes)) is graph.scopes["PUBLIC"]
        assert graph.profiles["reader"].datasets["alpha"].target is dataset
        assert not hasattr(dataset, "loader")
        assert not hasattr(dataset, "view_data")
        assert repository.materialize() is graph


def test_snapshot_preserves_shared_table_references_and_cycles(django_assert_num_queries):
    Publisher.objects.create(
        id="agency", name="Agency", schema_data='{"id": "agency", "name": "Agency"}'
    )
    Scope.objects.create(
        id="public",
        name="Public",
        schema_ref="scopes/agency/public-access",
        schema_data='{"id": "PUBLIC"}',
    )
    Scope.objects.create(id="openbaar", name="Public", schema_data='{"id": "OPENBAAR"}')
    source = _table("source", {"target": {"type": "string", "relation": "beta:places"}})
    places = _table("places", {"back": {"type": "string", "relation": "alpha:source"}})
    alpha = _dataset("alpha", [{"$ref": "source/v1"}])
    alpha["versions"]["v2"] = {
        "status": "stable",
        "tables": [{"$ref": "source/v1"}],
    }
    alpha["versions"]["v3"] = {
        "status": "stable",
        "tables": [{"$ref": "source/copy"}],
    }
    _store_dataset(
        _dataset("alpha", [], title="Legacy API representation"),
        graph_snapshot={
            "formatVersion": 1,
            "dataset": alpha,
            "tables": {"source/v1": source, "source/copy": source},
        },
    )
    _store_dataset(
        _dataset("beta", [places], auth="PUBLIC"),
        enable_api=False,
        enable_db=False,
    )
    repository: GraphRepository = DatabaseGraphRepository()

    with django_assert_num_queries(1):
        graph = repository.materialize()

    with django_assert_num_queries(0):
        alpha = graph.get_dataset("alpha")
        source = alpha.get_version("v1").tables[0]
        assert alpha.title is None
        assert alpha.get_version("v2").tables[0] is source
        assert alpha.get_version("v3").tables[0] is not source
        places = graph.get_dataset("beta").get_table_by_id("places")
        assert source.get_field_by_id("target").related_table is places
        assert places.get_field_by_id("back").related_table is source
        assert next(iter(alpha.scopes)) is graph.scopes["PUBLIC"]


def test_snapshot_preserves_authored_field_and_version_order():
    table = _table("source", {})
    table["schema"]["properties"] = {
        "zFirst": {"type": "string"},
        "aSecond": {"type": "string"},
        "id": {"type": "string"},
    }
    data = _dataset("alpha", [table], auth="OPENBAAR")
    data.pop("publisher")
    data["versions"] = {"v2": deepcopy(data["versions"]["v1"]), **data["versions"]}
    _store_dataset(
        data,
        graph_snapshot={"formatVersion": 1, "dataset": data, "tables": {}},
    )
    Scope.objects.create(id="openbaar", name="Public", schema_data='{"id": "OPENBAAR"}')

    dataset = DatabaseGraphRepository().materialize().get_dataset("alpha")

    assert tuple(version.id for version in dataset.versions) == ("v2", "v1")
    assert tuple(field.id for field in dataset.tables[0].fields) == ("zFirst", "aSecond", "id")


def test_missing_snapshot_reference_is_explicit_and_failed_load_can_be_retried():
    data = _dataset("alpha", [{"$ref": "source/missing"}], auth="OPENBAAR")
    data.pop("publisher")
    row = _store_dataset(
        data,
        graph_snapshot={"formatVersion": 1, "dataset": data, "tables": {}},
    )
    Scope.objects.create(id="openbaar", name="Public", schema_data='{"id": "OPENBAAR"}')
    repository: GraphRepository = DatabaseGraphRepository()

    with pytest.raises(DatasetTableNotFound, match="alpha.*v1.*source/missing"):
        repository.materialize()

    Dataset.objects.filter(pk=row.pk).update(
        graph_snapshot=json.dumps(
            {
                "formatVersion": 1,
                "dataset": data,
                "tables": {"source/missing": _table("source", {})},
            }
        )
    )
    first = repository.materialize()
    assert first.get_dataset("alpha").tables[0].id == "source"

    Dataset.objects.filter(pk=row.pk).update(
        graph_snapshot=json.dumps(
            {
                "formatVersion": 1,
                "dataset": {**data, "title": "Changed catalog"},
                "tables": {"source/missing": _table("source", {})},
            }
        )
    )
    assert repository.materialize() is first
    assert first.get_dataset("alpha").title is None

    repository.clear()
    updated = repository.materialize()
    assert updated is not first
    assert updated.get_dataset("alpha").title == "Changed catalog"
    assert first.get_dataset("alpha").title is None


def test_legacy_inline_copies_do_not_silently_invent_table_identity():
    data = _dataset("alpha", [_table("source", {})], auth="OPENBAAR")
    data.pop("publisher")
    data["versions"]["v2"] = data["versions"]["v1"]
    _store_dataset(data)
    Scope.objects.create(id="openbaar", name="Public", schema_data='{"id": "OPENBAAR"}')

    with pytest.raises(ValueError, match="alpha.*source.*identity.*graph_snapshot"):
        DatabaseGraphRepository().materialize()


def _persist_repository(root):
    for path in (root / "publishers").glob("*.json"):
        data = json.loads(path.read_text())
        Publisher.objects.create(id=data["id"], name=data["name"], schema_data=path.read_text())
    for path in (root / "scopes").glob("*/*.json"):
        data = json.loads(path.read_text())
        Scope.objects.create(
            id=data["id"],
            name=data["name"],
            schema_ref=path.relative_to(root).with_suffix("").as_posix(),
            schema_data=path.read_text(),
        )
    for path in (root / "profiles").glob("*.json"):
        data = json.loads(path.read_text())
        Profile.objects.create(
            id=data["id"],
            name=data.get("name", data["id"]),
            scopes=json.dumps(data["scopes"]),
            schema_data=path.read_text(),
        )
    for path in (root / "datasets").glob("*/dataset.json"):
        data = json.loads(path.read_text())
        inline = deepcopy(data)
        tables = {}
        for version_id, version in data["versions"].items():
            resolved = []
            for table in version["tables"]:
                if "$ref" in table:
                    ref = table["$ref"]
                    tables[ref] = json.loads((path.parent / f"{ref}.json").read_text())
                    table = tables[ref]
                resolved.append(table)
            inline["versions"][version_id]["tables"] = resolved
        _store_dataset(
            inline,
            graph_snapshot={"formatVersion": 1, "dataset": data, "tables": tables},
        )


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


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_data", "not-json"),
        ("schema_data", "[]"),
        ("graph_snapshot", {}),
        ("graph_snapshot", {"formatVersion": 2, "dataset": {}, "tables": {}}),
        ("graph_snapshot", {"formatVersion": 1, "dataset": [], "tables": {}}),
        ("graph_snapshot", {"formatVersion": 1, "dataset": {}, "tables": []}),
    ],
)
def test_invalid_snapshot_storage_is_reported_without_legacy_fallback(field, value):
    row = _store_dataset(_dataset("alpha", []))
    if field == "graph_snapshot":
        value = json.dumps(value)
    Dataset.objects.filter(pk=row.pk).update(**{field: value})

    with pytest.raises(ValueError, match=f"dataset snapshot.*{row.pk}"):
        DatabaseGraphRepository().materialize()


@pytest.mark.parametrize(
    ("model", "documents", "error"),
    [
        (Dataset, [_dataset("alpha", []), _dataset("alpha", [])], ValueError),
        (Publisher, [{"id": "agency"}, {"id": "agency"}], ValueError),
        (Scope, [{"id": "PUBLIC"}, {"id": "public"}], DuplicateScopeId),
        (Profile, [{"id": "reader"}, {"id": "reader"}], DuplicateProfileId),
    ],
)
def test_duplicate_authored_ids_are_not_hidden_by_distinct_database_keys(model, documents, error):
    rows = []
    for index, document in enumerate(documents):
        options = {"path": str(index)} if model is Dataset else {"id": str(index)}
        rows.append(model(name=str(index), schema_data=json.dumps(document), **options))
    model.objects.bulk_create(rows)

    with pytest.raises(error, match="Duplicate|already used"):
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
def test_missing_catalog_references_are_not_loaded_from_external_sources(
    tmp_path, requests_mock, missing_kind, error
):
    _repository(tmp_path)
    if missing_kind == "dataset":
        (tmp_path / "datasets" / "beta" / "dataset.json").unlink()
    elif missing_kind == "table":
        path = tmp_path / "datasets" / "beta" / "dataset.json"
        data = json.loads(path.read_text())
        data["versions"]["v1"]["tables"] = []
        _write_json(path, data)
    elif missing_kind == "publisher":
        (tmp_path / "publishers" / "agency.json").unlink()
    else:
        (tmp_path / "scopes" / "agency" / "public-access.json").unlink()
    _persist_repository(tmp_path)

    with pytest.raises(error):
        DatabaseGraphRepository().materialize()
    assert not requests_mock.called


def test_legacy_import_remains_readable_and_does_not_leave_an_outdated_snapshot(tmp_path):
    _repository(tmp_path)
    _persist_repository(tmp_path)
    Dataset.objects.filter(name="alpha").delete()
    schema = get_schema_loader(str(tmp_path / "datasets")).get_dataset("alpha")
    legacy = Dataset.create_for_schema(schema)
    first = DatabaseGraphRepository().materialize()
    assert (
        first.get_dataset("alpha").tables[0].fields[1].related_table
        is first.get_dataset("beta").tables[0]
    )
    assert first.get_dataset("alpha").publisher is first.publishers["agency"]
    assert next(iter(first.get_dataset("alpha").scopes)) is first.scopes["PUBLIC"]

    Dataset.objects.filter(pk=legacy.pk).update(
        graph_snapshot=json.dumps(
            {
                "formatVersion": 1,
                "dataset": schema.json_data(inline_tables=True),
                "tables": {},
            }
        )
    )
    legacy = Dataset.objects.get(pk=legacy.pk)
    schema["title"] = "Updated by a legacy import"
    assert legacy.save_for_schema(schema, path="alpha")

    updated = DatabaseGraphRepository().materialize()
    assert updated.get_dataset("alpha").title == "Updated by a legacy import"


@pytest.mark.parametrize("operation", ["soft-delete", "save", "deferred", "excluded-schema"])
def test_operational_writes_preserve_shared_table_snapshots(tmp_path, operation):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    data = json.loads(path.read_text())
    _write_json(path.parent / "places" / "v1.json", data["versions"]["v1"]["tables"][0])
    data["versions"]["v1"]["tables"] = [{"$ref": "places/v1"}]
    data["versions"]["v2"] = deepcopy(data["versions"]["v1"])
    _write_json(path, data)
    _persist_repository(tmp_path)
    repository: GraphRepository = DatabaseGraphRepository()
    before = repository.materialize().get_dataset("beta")
    assert before.get_version("v1").tables[0] is before.get_version("v2").tables[0]

    if operation == "soft-delete":
        call_command("soft_delete_schemas", "beta")
    else:
        queryset = Dataset.objects
        if operation == "deferred":
            queryset = queryset.defer("schema_data")
        row = queryset.get(name="beta")
        if operation == "deferred":
            assert row.schema_data
        if operation == "excluded-schema":
            changed = json.loads(row.schema_data)
            changed["title"] = "Not persisted"
            row.schema_data = json.dumps(changed)
        row.enable_db = False
        row.save(update_fields=["enable_db"] if operation == "excluded-schema" else None)

    repository.clear()
    after = repository.materialize().get_dataset("beta")
    assert after.title is None
    assert after.get_version("v1").tables[0] is after.get_version("v2").tables[0]
