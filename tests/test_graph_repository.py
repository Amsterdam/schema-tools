import json
from datetime import date, datetime, timedelta, timezone

import pytest
import requests
from more_ds.network.url import URL

from schematools.domain.graph import JsonDatasetGraphRepository
from schematools.domain.graph.objects import ContactPoint, PermissionLevel, RelationKind, SemVer
from schematools.exceptions import (
    DatasetFieldNotFound,
    DatasetNotFound,
    DatasetTableNotFound,
    DuplicateProfileId,
    DuplicateScopeId,
    PublisherNotFound,
    SchemaObjectNotFound,
    ScopeNotFound,
)
from tests.conftest import DummySessionMaker


def _write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def _table(table_id, properties):
    return {
        "id": table_id,
        "type": "table",
        "version": "1.0.0",
        "schema": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "identifier": ["id"],
            "required": ["id"],
            "properties": {
                "id": {"type": "string"},
                **properties,
            },
        },
    }


def _dataset(dataset_id, tables, **properties):
    return {
        "id": dataset_id,
        "type": "dataset",
        "publisher": "agency",
        "defaultVersion": "v1",
        "auth": {"$ref": "scopes/agency/public-access"},
        "versions": {
            "v1": {
                "status": "stable",
                "enableAPI": True,
                "tables": tables,
            }
        },
        **properties,
    }


def _repository(root):
    _write_json(
        root / "publishers" / "agency.json",
        {"id": "agency", "type": "publisher", "name": "Agency"},
    )
    _write_json(
        root / "scopes" / "agency" / "public-access.json",
        {
            "id": "PUBLIC",
            "type": "scope",
            "name": "Public",
            "owner": {"$ref": "publishers/agency"},
        },
    )
    _write_json(
        root / "scopes" / "agency" / "openbaar.json",
        {
            "id": "OPENBAAR",
            "type": "scope",
            "name": "Openbaar",
            "owner": {"$ref": "publishers/agency"},
        },
    )
    _write_json(
        root / "datasets" / "alpha" / "dataset.json",
        _dataset(
            "alpha",
            [
                _table(
                    "source",
                    {
                        "target": {"type": "string", "relation": "beta:places"},
                        "nested_items": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "nested_target": {
                                        "type": "string",
                                        "relation": "beta:places",
                                    }
                                },
                            },
                        },
                    },
                )
            ],
        ),
    )
    _write_json(
        root / "datasets" / "beta" / "dataset.json",
        _dataset("beta", [_table("places", {})]),
    )
    _write_json(
        root / "datasets" / "unused" / "dataset.json",
        _dataset("unused", [_table("unreferenced", {})]),
    )
    _write_json(
        root / "profiles" / "reader.json",
        {
            "id": "reader",
            "name": "Reader",
            "scopes": ["PUBLIC"],
            "datasets": {
                "alpha": {
                    "permissions": "read",
                    "tables": {"source": {"permissions": "read"}},
                }
            },
        },
    )
    _write_json(
        root / "profiles" / "unused.json",
        {"id": "unused", "scopes": ["PUBLIC"]},
    )


def test_materialize_builds_complete_graph_with_shared_resolved_references(tmp_path):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha_data = json.loads(alpha_path.read_text())
    alpha_data["versions"]["v1"]["exports"] = [
        {
            "name": "source-export",
            "tables": ["source"],
            "scopes": ["PUBLIC"],
            "filetypes": ["jsonl"],
        }
    ]
    _write_json(alpha_path, alpha_data)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()

    alpha = graph.get_dataset("alpha")
    beta = graph.get_dataset("beta")
    source = alpha.get_table_by_id("source")
    places = beta.get_table_by_id("places")
    relation = source.get_field_by_id("target").relation
    nested_relation = source.get_field_by_id("nested_items").subfields[0].relation
    scope = graph.scopes["PUBLIC"]
    publisher = graph.publishers["agency"]

    assert set(graph.datasets) == {"alpha", "beta", "unused"}
    assert set(graph.profiles) == {"reader", "unused"}
    assert set(graph.publishers) == {"agency"}
    assert set(graph.scopes) == {"PUBLIC", "OPENBAAR"}
    assert relation.target is places
    assert relation.kind is RelationKind.ONE_TO_MANY
    assert relation.target_fields[0] is places.identifier_fields[0]
    assert nested_relation.target is places
    assert source.dataset is alpha
    assert alpha.publisher is publisher
    assert scope.owner is publisher
    assert graph.profiles["reader"].datasets["alpha"].target is alpha
    assert graph.profiles["reader"].datasets["alpha"].tables["source"].target is source
    assert next(iter(alpha.scopes)) is scope
    export = alpha.get_version("v1").exports[0]
    assert export.table_ids == ("source",)
    assert next(iter(export.scopes)) is scope


@pytest.mark.parametrize(
    ("timestamp", "expected_timestamp", "contact_point", "expected_contact"),
    [
        (
            "2026-12-03T13:48:00Z",
            datetime(2026, 12, 3, 13, 48, tzinfo=timezone.utc),
            {"name": "Data team", "email": "team@example.org"},
            ContactPoint("Data team", "team@example.org"),
        ),
        (
            "2026-12-03T13:48:00+02:00",
            datetime(2026, 12, 3, 13, 48, tzinfo=timezone(timedelta(hours=2))),
            {"name": "Data team"},
            ContactPoint(name="Data team"),
        ),
        (
            "2026-12-03t13:48:00z",
            datetime(2026, 12, 3, 13, 48, tzinfo=timezone.utc),
            {"email": "team@example.org"},
            ContactPoint(email="team@example.org"),
        ),
    ],
)
def test_materialize_populates_consumer_metadata(
    tmp_path, timestamp, expected_timestamp, contact_point, expected_contact
):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data.update(
        owner="City",
        creator="Source holder",
        authorizationGrantor="Access team",
        dateCreated=timestamp,
        theme=["transport", "environment"],
        keywords=["roads", "places"],
        contactPoint=contact_point,
    )
    data["versions"]["v1"]["version"] = "1.2.3"
    _write_json(path, data)

    dataset = JsonDatasetGraphRepository(tmp_path).materialize().get_dataset("alpha")

    assert dataset.owner == "City"
    assert dataset.creator == "Source holder"
    assert dataset.authorization_grantor == "Access team"
    assert dataset.date_created is not None
    assert dataset.date_created == expected_timestamp
    assert dataset.date_created.utcoffset() == expected_timestamp.utcoffset()
    assert dataset.theme == ("transport", "environment")
    assert dataset.keywords == ("roads", "places")
    assert dataset.contact_point == expected_contact
    version = dataset.get_version("v1")
    assert version.semantic_version is not None
    assert version.semantic_version == SemVer("1.2.3")
    assert version.semantic_version.minor == 2
    assert version.id == version.version == dataset.default_version == "v1"
    assert version.tables[0].version == SemVer("1.0.0")


@pytest.mark.parametrize(
    "values", [None, [], ["draft", "published"], [0, False, None, {"value": [1, 2]}, ["nested"]]]
)
def test_materialize_preserves_declared_enum_values_on_fields_and_subfields(tmp_path, values):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    field = {"type": "string"}
    if values is not None:
        field["enum"] = values
    properties = data["versions"]["v1"]["tables"][0]["schema"]["properties"]
    properties.update(
        state=field,
        details={"type": "object", "properties": {"state": field}},
        entries={
            "type": "array",
            "items": {"type": "object", "properties": {"state": field}},
        },
    )
    _write_json(path, data)

    table = JsonDatasetGraphRepository(tmp_path).materialize().get_dataset("alpha").tables[0]

    expected = tuple(values) if values is not None else None
    for field in (
        table.get_field_by_id("state"),
        table.get_field_by_id("details").get_field_by_id("state"),
        table.get_field_by_id("entries").get_field_by_id("state"),
    ):
        assert field.enum == expected
        if field.enum is not None:
            assert json.dumps(field.enum) == json.dumps(values)


def test_materialize_keeps_missing_consumer_metadata_absent(tmp_path):
    _repository(tmp_path)

    dataset = JsonDatasetGraphRepository(tmp_path).materialize().get_dataset("alpha")

    assert dataset.owner is None
    assert dataset.creator is None
    assert dataset.authorization_grantor is None
    assert dataset.date_created is None
    assert dataset.contact_point is None
    assert dataset.theme == ()
    assert dataset.keywords == ()
    assert dataset.get_version("v1").semantic_version is None


@pytest.mark.parametrize("property_name", ["dateCreated", "version"])
def test_materialize_reports_invalid_consumer_metadata(tmp_path, property_name):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    target = data["versions"]["v1"] if property_name == "version" else data
    target[property_name] = "invalid"
    _write_json(path, data)

    with pytest.raises(ValueError):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize("parent_first", [True, False])
def test_materialize_resolves_subresource_backlink_on_child_regardless_of_order(
    tmp_path, parent_first
):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    parent = _table("brugVast", {})
    parent["subresources"] = {"alpha:brug_vast_elementen": "brugVast"}
    child = _table("brugVastElementen", {"brugVast": {"type": "string", "relation": "alpha:brug_vast"}})
    data["versions"]["v1"]["tables"].extend([parent, child] if parent_first else [child, parent])
    _write_json(path, data)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()

    dataset = graph.get_dataset("alpha")
    parent_table = dataset.get_table_by_id("brugVast")
    child_table = dataset.get_table_by_id("brugVastElementen")
    (subresource,) = parent_table.subresources
    assert subresource.table is child_table
    assert subresource.field is child_table.get_field_by_id("brugVast")
    assert subresource.field.table is child_table
    assert subresource.field.relation.target is parent_table


def test_materialize_rejects_missing_subresource_field_even_if_parent_has_it(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    parent = _table("brugVast", {"brugVast": {"type": "string"}})
    parent["subresources"] = {"alpha:brug_vast_elementen": "brugVast"}
    data["versions"]["v1"]["tables"].extend([parent, _table("brugVastElementen", {})])
    _write_json(path, data)

    with pytest.raises(
        DatasetFieldNotFound,
        match="Subresource field 'brugVast'.*'brugVastElementen'.*alpha.brugVast",
    ):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize("selection", [["source_nested_items", "source", "future_table"], "*"])
def test_materialize_preserves_export_selections_and_effective_order(tmp_path, selection):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    version = data["versions"]["v1"]
    version["tables"].append(_table("other", {}))
    version["exports"] = [
        {
            "name": "selection",
            "tables": selection,
            "scopes": ["PUBLIC", "OPENBAAR"],
            "filetypes": ["jsonl", "csv"],
        },
        {
            "name": "single",
            "tables": ["source"],
            "scopes": ["PUBLIC"],
            "filetypes": ["csv"],
        },
    ]
    _write_json(path, data)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()
    dataset = graph.get_dataset("alpha")
    domain_version = dataset.get_version("v1")
    exports = domain_version.exports

    assert [(export.filetype, export.name) for export in exports] == [
        ("csv", "single"),
        ("csv", "selection"),
        ("csv", "selection"),
        ("jsonl", "selection"),
        ("jsonl", "selection"),
    ]
    for export in exports[1:]:
        assert export.table_ids == ("*" if selection == "*" else tuple(selection))
        assert export.dataset is dataset
        assert export.version is domain_version
        assert next(iter(export.scopes)) is graph.scopes[next(iter(export.scopes)).id]
    assert dataset.table_ids == ["source", "other"]


@pytest.mark.parametrize("datasets_root", [False, True])
def test_materialize_caches_snapshot_until_clear(tmp_path, datasets_root):
    _repository(tmp_path)
    repository = JsonDatasetGraphRepository(tmp_path / "datasets" if datasets_root else tmp_path)

    first = repository.materialize()
    _write_json(
        tmp_path / "datasets" / "unused" / "dataset.json",
        _dataset("unused", [_table("unreferenced", {})], title="Changed"),
    )

    assert repository.materialize() is first
    assert first.get_dataset("unused").title is None

    repository.clear()
    updated = repository.materialize()

    assert updated is not first
    assert updated.get_dataset("unused").title == "Changed"


def test_materialize_converts_profile_permissions_without_schema_wrappers(tmp_path):
    _repository(tmp_path)
    profile_path = tmp_path / "profiles" / "reader.json"
    profile = json.loads(profile_path.read_text())
    profile_dataset = profile["datasets"]["alpha"]
    profile_dataset["tables"]["source"] = {
        "fields": {"target": "letters:3"},
        "mandatoryFilterSets": [["id", "target"], ["id"]],
    }
    _write_json(profile_path, profile)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()
    profile_table = graph.profiles["reader"].datasets["alpha"].tables["source"]

    assert profile_table.permissions.level is PermissionLevel.SUBOBJECTS_ONLY
    assert profile_table.mandatory_filtersets == (("id", "target"), ("id",))
    assert (
        profile_table.field_permissions[
            graph.get_dataset("alpha").get_table_by_id("source").get_field_by_id("target")
        ].level
        is PermissionLevel.LETTERS
    )
    assert (
        profile_table.field_permissions[
            graph.get_dataset("alpha").get_table_by_id("source").get_field_by_id("target")
        ].sub_value
        == "3"
    )


def test_reused_authored_table_reference_has_one_domain_identity(tmp_path):
    _repository(tmp_path)
    beta_path = tmp_path / "datasets" / "beta"
    dataset_file = beta_path / "dataset.json"
    beta = json.loads(dataset_file.read_text())
    table = beta["versions"]["v1"]["tables"][0]
    _write_json(beta_path / "tables" / "places" / "v1.0.0.json", table)
    beta["versions"]["v1"]["tables"] = [{"$ref": "tables/places/v1.0.0"}]
    beta["versions"]["v2"] = {
        "status": "stable",
        "enableAPI": True,
        "tables": [{"$ref": "tables/places/v1.0.0"}],
    }
    _write_json(dataset_file, beta)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()
    dataset = graph.get_dataset("beta")

    assert dataset.get_version("v1").tables[0] is dataset.get_version("v2").tables[0]


def test_materialize_resolves_loose_relations_to_temporal_tables(tmp_path):
    _repository(tmp_path)
    beta_path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    places = beta["versions"]["v1"]["tables"][0]
    places["schema"]["properties"].update(
        {
            "sequence": {"type": "integer"},
            "valid_from": {"type": "string", "format": "date"},
            "valid_until": {"type": "string", "format": "date"},
        }
    )
    places["temporal"] = {
        "identifier": "sequence",
        "dimensions": {"valid_time": ["valid_from", "valid_until"]},
    }
    _write_json(beta_path, beta)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()
    relation = (
        graph.get_dataset("alpha").get_table_by_id("source").get_field_by_id("target").relation
    )

    assert relation.loose
    assert relation.target_fields == (
        graph.get_dataset("beta").get_table_by_id("places").fields[0],
    )
    assert graph.get_dataset("beta").get_table_by_id("places").temporal.identifier == "sequence"


def test_materialize_fails_for_unavailable_dataset_relation(tmp_path):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha["versions"]["v1"]["tables"][0]["schema"]["properties"]["target"]["relation"] = (
        "missing:places"
    )
    _write_json(alpha_path, alpha)

    with pytest.raises(DatasetNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_materialize_fails_for_unavailable_table_reference(tmp_path):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha["versions"]["v1"]["tables"][0]["schema"]["properties"]["target"]["relation"] = (
        "beta:missing"
    )
    _write_json(alpha_path, alpha)

    with pytest.raises(DatasetTableNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_materialize_fails_for_unavailable_publisher_reference(tmp_path):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha["publisher"] = {"$ref": "publishers/missing"}
    _write_json(alpha_path, alpha)

    with pytest.raises(PublisherNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_materialize_fails_for_unavailable_scope_reference(tmp_path):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    alpha["auth"] = {"$ref": "scopes/agency/missing"}
    _write_json(alpha_path, alpha)

    with pytest.raises(ScopeNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_materialize_fails_for_profile_dataset_and_table_references(tmp_path):
    _repository(tmp_path)
    profile_path = tmp_path / "profiles" / "reader.json"
    profile = json.loads(profile_path.read_text())
    profile["datasets"] = {"missing": {"permissions": "read"}}
    _write_json(profile_path, profile)

    with pytest.raises(DatasetNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()

    _repository(tmp_path)
    profile = json.loads(profile_path.read_text())
    profile["datasets"]["alpha"]["tables"] = {"missing": {"permissions": "read"}}
    _write_json(profile_path, profile)

    with pytest.raises(DatasetTableNotFound, match="missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize("datasets_root", [False, True])
def test_materialize_loads_complete_graph_from_url(tmp_path, monkeypatch, datasets_root):
    _repository(tmp_path)
    base = URL("https://schemas.example.test/repository")
    responses = DummySessionMaker()
    request_urls = []
    table_files = []

    class Response:
        status_code = 200

        def __init__(self, content):
            self.content = content

        def json(self):
            return self.content

        def raise_for_status(self):
            return None

    def fake_get(url, timeout):
        request_urls.append(url)
        return Response(responses.fetch_content_for(url))

    class RouteSession:
        def __enter__(self):
            return self

        def __exit__(self, *exc_info):
            return None

        def get(self, url, timeout):
            return fake_get(url, timeout)

    monkeypatch.setattr(requests, "Session", RouteSession)
    monkeypatch.setattr(requests, "get", fake_get)

    datasets = sorted((tmp_path / "datasets").iterdir())
    responses.add_route(
        base / "datasets" / "index",
        {path.name: path.name for path in datasets},
    )
    for path in datasets:
        dataset_path = path / "dataset.json"
        dataset_data = json.loads(dataset_path.read_text())
        for version in dataset_data["versions"].values():
            table_refs = []
            for table in version["tables"]:
                table_ref = f"{table['id']}/v1.0.0"
                table_path = path / f"{table_ref}.json"
                _write_json(table_path, table)
                table_files.append((path.name, table_ref, table_path))
                table_refs.append({"$ref": table_ref})
            version["tables"] = table_refs
        _write_json(dataset_path, dataset_data)
        responses.add_route(
            base / "datasets" / path.name / "dataset",
            dataset_data,
        )
    for dataset_id, table_ref, table_path in table_files:
        responses.add_route(
            base / "datasets" / dataset_id / table_ref,
            json.loads(table_path.read_text()),
        )
    responses.add_route(base / "publishers" / "index", ["agency"])
    responses.add_route(
        base / "publishers" / "agency",
        json.loads((tmp_path / "publishers" / "agency.json").read_text()),
    )
    responses.add_route(
        base / "scopes" / "index",
        {"agency": ["openbaar", "public-access"]},
    )
    for scope in ("openbaar", "public-access"):
        responses.add_route(
            base / "scopes" / "agency" / scope,
            json.loads((tmp_path / "scopes" / "agency" / f"{scope}.json").read_text()),
        )
    responses.add_route(
        base / "profiles" / "index",
        {"agency": ["reader", "unused"]},
    )
    for profile in ("reader", "unused"):
        responses.add_route(
            base / "profiles" / "agency" / profile,
            json.loads((tmp_path / "profiles" / f"{profile}.json").read_text()),
        )

    graph = JsonDatasetGraphRepository(base / "datasets" if datasets_root else base).materialize()
    requests_after_materialize = len(request_urls)

    assert set(graph.datasets) == {"alpha", "beta", "unused"}
    assert graph.get_dataset("alpha").get_table_by_id("source").get_field_by_id(
        "target"
    ).related_table is graph.get_dataset("beta").get_table_by_id("places")
    assert len(request_urls) == requests_after_materialize


@pytest.mark.parametrize("directory", ["datasets", "publishers", "scopes", "profiles"])
@pytest.mark.parametrize("regular_file", [False, True])
def test_repository_reports_missing_or_invalid_directories(tmp_path, directory, regular_file):
    for name in ("datasets", "publishers", "scopes", "profiles"):
        if name != directory:
            (tmp_path / name).mkdir()
        elif regular_file:
            (tmp_path / name).write_text("")

    expected_error = ValueError if regular_file else FileNotFoundError
    with pytest.raises(expected_error, match=directory):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize(
    ("path", "definition", "error"),
    [
        ("datasets/duplicate/dataset.json", _dataset("alpha", []), ValueError),
        (
            "scopes/other/duplicate.json",
            {"id": "public", "type": "scope"},
            DuplicateScopeId,
        ),
        ("profiles/duplicate.json", {"id": "reader"}, DuplicateProfileId),
    ],
)
def test_repository_rejects_duplicate_definition_ids(tmp_path, path, definition, error):
    _repository(tmp_path)
    _write_json(tmp_path / path, definition)

    with pytest.raises(error, match="already used|Duplicate dataset"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_repository_ignores_index_files_and_non_dataset_documents(tmp_path):
    _repository(tmp_path)
    for path in (
        "publishers/index.json",
        "publishers/publishers.json",
        "scopes/agency/index.json",
        "profiles/index.json",
        "datasets/other/dataset.json",
    ):
        _write_json(tmp_path / path, {"type": "index"})

    graph = JsonDatasetGraphRepository(tmp_path).materialize()

    assert set(graph.datasets) == {"alpha", "beta", "unused"}
    assert set(graph.publishers) == {"agency"}
    assert set(graph.scopes) == {"PUBLIC", "OPENBAAR"}
    assert set(graph.profiles) == {"reader", "unused"}


@pytest.mark.parametrize(
    ("resource", "status", "error"),
    [
        ("index", 404, SchemaObjectNotFound),
        ("index", 500, requests.HTTPError),
        ("table", 404, DatasetTableNotFound),
    ],
)
def test_http_repository_reports_retrieval_failures(requests_mock, resource, status, error):
    base = "https://schemas.example.test/repository"
    location = f"{base}/datasets/index"
    if resource == "table":
        requests_mock.get(location, json={"alpha": "alpha"})
        requests_mock.get(
            f"{base}/datasets/alpha/dataset",
            json=_dataset("alpha", [{"$ref": "source/v1.0.0"}]),
        )
        location = f"{base}/datasets/alpha/source/v1.0.0"
    requests_mock.get(location, status_code=status)

    with pytest.raises(error):
        JsonDatasetGraphRepository(base).materialize()


@pytest.mark.parametrize(
    "index",
    [{"different": "alpha"}, {"alpha": "alpha", "second": "alpha"}],
)
def test_http_repository_rejects_inconsistent_dataset_indexes(requests_mock, index):
    base = "https://schemas.example.test/repository"
    requests_mock.get(f"{base}/datasets/index", json=index)
    requests_mock.get(f"{base}/datasets/alpha/dataset", json=_dataset("alpha", []))

    with pytest.raises(ValueError, match="does not match|Duplicate dataset"):
        JsonDatasetGraphRepository(base).materialize()


def test_repository_reports_missing_referenced_table_files(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v1"]["tables"] = [{"$ref": "source/missing"}]
    _write_json(path, data)

    with pytest.raises(DatasetTableNotFound, match="source/missing"):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize(
    "auth",
    [
        {"id": "PUBLIC"},
        {"$ref": "/scopes/agency/public-access.json"},
        {"$ref": "https://schemas.example.test/scopes/agency/public"},
        "PuBlIc",
    ],
)
def test_materialize_resolves_scope_aliases_to_canonical_nodes(tmp_path, auth):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["auth"] = auth
    _write_json(path, data)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()

    assert next(iter(graph.get_dataset("alpha").scopes)) is graph.scopes["PUBLIC"]


@pytest.mark.parametrize("auth", [{}, 42])
def test_materialize_rejects_invalid_scope_references(tmp_path, auth):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["auth"] = auth
    _write_json(path, data)

    with pytest.raises(ScopeNotFound, match="Invalid scope reference"):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize("publisher", ["Agency", {"id": "agency"}, {"$ref": "publishers/agency"}])
def test_materialize_resolves_legacy_publisher_forms(tmp_path, publisher):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["publisher"] = publisher
    _write_json(path, data)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()

    assert graph.get_dataset("alpha").publisher is graph.publishers["agency"]


def test_materialize_reports_unavailable_scope_owners(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "scopes" / "agency" / "public-access.json"
    scope = json.loads(path.read_text())
    scope["owner"] = {"$ref": "publishers/missing"}
    _write_json(path, scope)

    with pytest.raises(PublisherNotFound, match="missing.*scope 'PUBLIC'"):
        JsonDatasetGraphRepository(tmp_path).materialize()


def test_materialize_normalizes_field_metadata_and_version_dates(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    version = data["versions"]["v1"]
    version.update(releaseDate="2026-01-01", endSupportDate="2027-12-31")
    table = version["tables"][0]
    table["zoom"] = {"min": 4, "max": 20}
    table["metadata"] = {"source": "legacy"}
    table["schema"]["properties"]["distance"] = {
        "type": "number",
        "faker": {"name": "random_int", "min": 1, "max": 10},
        "unit": {"type": "UCUM", "value": "m"},
    }
    _write_json(path, data)

    dataset = JsonDatasetGraphRepository(tmp_path).materialize().get_dataset("alpha")
    version = dataset.get_version("v1")
    table = version.get_table_by_id("source")
    distance = table.get_field_by_id("distance")

    assert version.release_date == date(2026, 1, 1)
    assert version.end_support_date == date(2027, 12, 31)
    assert (table.min_zoom, table.max_zoom) == (4, 20)
    assert table.metadata == {"source": "legacy"}
    assert distance.unit == "m"
    assert distance.faker is not None
    assert distance.faker.name == "random_int"
    assert distance.faker.properties == {"min": 1, "max": 10}


@pytest.mark.parametrize("field_type", ["object", "array"])
@pytest.mark.parametrize("complete_identifier", [False, True])
def test_materialize_resolves_composite_temporal_relations(
    tmp_path, field_type, complete_identifier
):
    _repository(tmp_path)
    beta_path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    places = beta["versions"]["v1"]["tables"][0]
    places["schema"]["properties"] = {
        "code": {"type": "string"},
        "sequence": {"type": "integer"},
        "validFrom": {"type": "string", "format": "date-time"},
        "validUntil": {"type": "string", "format": "date-time"},
    }
    places["schema"]["identifier"] = ["code", "sequence"]
    places["schema"]["required"] = ["code", "sequence"]
    places["temporal"] = {
        "identifier": "sequence",
        "dimensions": {"valid": ["validFrom", "validUntil"]},
    }
    _write_json(beta_path, beta)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    properties = {
        "code": {"type": "string"},
        "validFrom": {"type": "string", "format": "date-time"},
    }
    if complete_identifier:
        properties["sequence"] = {"type": "integer"}
    definition = {"type": field_type, "relation": "beta:places"}
    if field_type == "array":
        definition["items"] = {"type": "object", "properties": properties}
    else:
        definition["properties"] = properties
    alpha["versions"]["v1"]["tables"][0]["schema"]["properties"]["target"] = definition
    _write_json(alpha_path, alpha)

    graph = JsonDatasetGraphRepository(tmp_path).materialize()
    source = graph.get_dataset("alpha").get_table_by_id("source")
    target = graph.get_dataset("beta").get_table_by_id("places")
    relation = source.get_field_by_id("target").relation

    assert relation is not None
    assert relation.target is target
    assert relation.loose is not complete_identifier
    expected_ids = ("code", "sequence") if complete_identifier else ("code",)
    assert relation.target_fields == tuple(target.get_field_by_id(id_) for id_ in expected_ids)
    assert target.identifier_fields == (
        target.get_field_by_id("code"),
        target.get_field_by_id("sequence"),
    )
    synthetic_id = target.get_field_by_id("id")
    assert synthetic_id.required
    assert synthetic_id.faker is not None
    assert synthetic_id.faker.name == "joiner"


def test_materialize_wires_reverse_relations_and_related_main_geometry(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    source = data["versions"]["v1"]["tables"][0]
    source["schema"]["properties"]["target"]["relation"] = "alpha:destination"
    source["schema"]["mainGeometry"] = "target"
    destination = _table(
        "destination", {"geometry": {"$ref": "https://geojson.org/schema/Point.json"}}
    )
    destination["schema"].update(
        mainGeometry="geometry",
        additionalRelations={
            "identifiers": {"table": "source", "field": "id"},
            "sources": {"table": "source", "field": "target", "format": "embedded"},
        },
    )
    data["versions"]["v1"]["tables"].append(destination)
    _write_json(path, data)

    dataset = JsonDatasetGraphRepository(tmp_path).materialize().get_dataset("alpha")
    source = dataset.get_table_by_id("source")
    destination = dataset.get_table_by_id("destination")
    field = source.get_field_by_id("target")
    reverse = destination.get_additional_relation_by_id("sources")

    assert field.relation is not None
    assert field.relation.reverse is reverse
    assert reverse.related_table is source
    assert reverse.related_field is field
    assert reverse.related_dataset is dataset
    assert reverse.format == "embedded"
    assert source.related_main_geometry_field is destination.get_field_by_id("geometry")
    assert source.has_relation_as_main_geometry


@pytest.mark.parametrize(
    "relation", [{"table": "missing", "field": "id"}, {"table": "source", "field": "missing"}]
)
def test_materialize_reports_unavailable_additional_relation_targets(tmp_path, relation):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["versions"]["v1"]["tables"][0]["schema"]["additionalRelations"] = {"reverse": relation}
    _write_json(path, data)

    with pytest.raises(DatasetTableNotFound, match="Additional relation 'reverse'"):
        JsonDatasetGraphRepository(tmp_path).materialize()


@pytest.mark.parametrize("missing_source", [False, True])
def test_materialize_wires_row_level_authorisation_and_reports_missing_fields(
    tmp_path, missing_source
):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    table = data["versions"]["v1"]["tables"][0]
    table["schema"]["properties"].update(
        isPublic={"type": "boolean"},
        secret={"type": "string"},
        details={"type": "object", "properties": {"protectedValue": {"type": "string"}}},
    )
    table["rowLevelAuth"] = {
        "source": "missing" if missing_source else "isPublic",
        "targets": ["secret", "protectedValue"],
        "authMap": {"true": ["OPENBAAR"], "false": ["PUBLIC"]},
    }
    _write_json(path, data)
    repository = JsonDatasetGraphRepository(tmp_path)
    if missing_source:
        with pytest.raises(DatasetFieldNotFound, match="missing"):
            repository.materialize()
        return

    graph = repository.materialize()
    table = graph.get_dataset("alpha").get_table_by_id("source")

    assert table.rla is not None
    assert table.rla.source is table.get_field_by_id("isPublic")
    assert table.rla.targets == (
        table.get_field_by_id("secret"),
        table.get_field_by_id("details").get_field_by_id("protectedValue"),
    )
    assert table.rla.auth_map == {
        True: frozenset({graph.scopes["OPENBAAR"]}),
        False: frozenset({graph.scopes["PUBLIC"]}),
    }


@pytest.mark.parametrize(
    ("table", "error", "message"),
    [
        ({"fields": {"missing": "read"}}, DatasetFieldNotFound, "Field 'missing' in profile"),
        ({}, RuntimeError, "no permissions are given"),
    ],
)
def test_materialize_reports_incomplete_profile_permissions(tmp_path, table, error, message):
    _repository(tmp_path)
    path = tmp_path / "profiles" / "reader.json"
    profile = json.loads(path.read_text())
    profile["datasets"]["alpha"]["tables"]["source"] = table
    _write_json(path, profile)

    with pytest.raises(error, match=message):
        JsonDatasetGraphRepository(tmp_path).materialize()
