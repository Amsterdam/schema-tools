import json
from copy import deepcopy

import pytest

from schematools.db.catalog import project_graph
from schematools.domain.graph import JsonGraphRepository
from schematools.domain.graph.objects import RelationKind
from schematools.domain.graph.repositories import GraphBuilder, materialize_catalog
from tests.test_graph_repository import _dataset, _repository, _table, _write_json


def test_catalog_roundtrip_preserves_consumer_metadata_and_resolved_references(
    tmp_path, monkeypatch
):
    _repository(tmp_path)
    alpha_path = tmp_path / "datasets" / "alpha" / "dataset.json"
    alpha = json.loads(alpha_path.read_text())
    source = alpha["versions"]["v1"]["tables"][0]
    source["schema"]["properties"].update(
        {
            "distance": {
                "type": "number",
                "unit": {"type": "UCUM", "value": "m"},
                "minimum": 0,
                "default": None,
                "constraints": {"unique": True},
            },
            "tags": {
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "string",
                    "enum": [],
                    "pattern": "^[a-z]+$",
                    "contentEncoding": "base64",
                },
            },
            "settings": {"type": "object", "additionalProperties": False},
        }
    )
    source["schema"]["properties"]["nested_items"]["items"]["additionalProperties"] = False
    alpha["versions"]["v1"]["exports"] = [
        {"name": "all", "tables": "*", "scopes": ["PUBLIC"], "filetypes": ["csv"]}
    ]
    alpha["versions"]["v2"] = {
        "status": "stable",
        "tables": [deepcopy(source)],
    }
    _write_json(alpha_path, alpha)
    beta_path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(beta_path.read_text())
    beta["versions"]["v1"]["tables"][0]["schema"]["properties"]["back"] = {
        "type": "string",
        "relation": "alpha:source",
    }
    _write_json(beta_path, beta)
    _write_json(
        tmp_path / "profiles" / "reader.json",
        {
            "id": "reader",
            "name": "Reader",
            "scopes": ["PUBLIC"],
            "datasets": {
                "alpha": {
                    "tables": {
                        "source": {
                            "fields": {"distance": "read"},
                            "mandatoryFilterSets": [["distance"]],
                        }
                    }
                }
            },
        },
    )

    def reject_snapshot_read(*args, **kwargs):
        pytest.fail("Source imports must construct the graph without decoding a snapshot.")

    with monkeypatch.context() as source_only:
        source_only.setattr(GraphBuilder, "from_snapshot", reject_snapshot_read)
        source_only.setattr("schematools.db.catalog.project_graph", reject_snapshot_read)
        graph = JsonGraphRepository(tmp_path).materialize()

    catalog = project_graph(graph)
    assert set(catalog.datasets["alpha"]) == {"dataset", "tables"}
    restored = materialize_catalog(catalog)

    dataset = restored.get_dataset("alpha")
    table = dataset.get_table_by_id("source")
    distance = table.get_field_by_id("distance")
    tags = table.get_field_by_id("tags")
    assert dataset.get_version("v2").tables[0] is table
    places = restored.get_dataset("beta").get_table_by_id("places")
    assert table.get_field_by_id("target").related_table is places
    assert places.get_field_by_id("back").related_table is table
    assert distance.unit == "m"
    assert distance.unit_type == "UCUM"
    assert distance.validation == {"minimum": 0, "default": None}
    assert distance.constraints == {"unique": True}
    assert tags.validation == {"minItems": 1}
    assert tags.items.enum == ()
    assert tags.items.validation == {"pattern": "^[a-z]+$", "contentEncoding": "base64"}
    assert table.get_field_by_id("settings").validation == {"additionalProperties": False}
    assert table.get_field_by_id("nested_items").items.validation == {
        "additionalProperties": False
    }
    assert next(iter(dataset.scopes)) is restored.scopes["PUBLIC"]
    assert dataset.publisher is restored.publishers["agency"]
    assert restored.scopes["PUBLIC"].owner is dataset.publisher
    profile = restored.profiles["reader"].datasets["alpha"].tables["source"]
    assert profile.target is table
    assert list(profile.field_permissions) == [distance]
    permission = profile.field_permissions[distance]
    assert permission.level.name == "READ"
    assert permission.source.endswith(".fields.distance")
    assert profile.mandatory_filtersets == (("distance",),)
    export = dataset.get_version("v1").exports[0]
    assert export.table_ids == "*"
    assert export.version is dataset.get_version("v1")
    assert export.dataset is dataset
    assert next(iter(export.scopes)) is restored.scopes["PUBLIC"]
    assert [field.id for field in table.fields][-3:] == ["distance", "tags", "settings"]
    assert project_graph(restored) == catalog


def test_snapshot_reconstruction_preserves_recorded_decisions(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(path.read_text())
    beta["versions"]["v2"] = deepcopy(beta["versions"]["v1"])
    beta["versions"]["v2"]["tables"][0]["version"] = "1.1.0"
    _write_json(path, beta)
    catalog = project_graph(JsonGraphRepository(tmp_path).materialize())
    dataset = catalog.datasets["beta"]["dataset"]
    dataset["default_version"] = "v2"
    for version in dataset["versions"]:
        version["is_default"] = version["id"] == "v2"
    relation = next(
        field["relation"]
        for field in catalog.datasets["alpha"]["tables"][0]["fields"]
        if field["id"] == "target"
    )
    relation.update(kind="one-to-one", loose=True, target_fields=None)
    permission = catalog.profiles["reader"]["profile"]["datasets"][0]["tables"][0]["permissions"]
    permission["source"] = "recorded permission origin"

    graph = GraphBuilder.from_snapshot(catalog)

    beta = graph.get_dataset("beta")
    field = graph.get_dataset("alpha").get_table_by_id("source").get_field_by_id("target")
    assert str(beta.tables[0].version) == "1.1.0"
    assert field.relation.target is beta.get_version("v1").tables[0]
    assert field.relation.kind is RelationKind.ONE_TO_ONE
    assert field.relation.loose
    assert field.relation.target_fields is None
    assert (
        graph.profiles["reader"].datasets["alpha"].tables["source"].permissions.source
        == "recorded permission origin"
    )
    assert project_graph(graph) == catalog


def test_table_identity_ignores_inline_and_reference_spelling(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "beta" / "dataset.json"
    beta = json.loads(path.read_text())
    table = beta["versions"]["v1"]["tables"][0]
    table["auth"] = "PUBLIC"
    copy = deepcopy(table)
    copy["version"] = "v1"
    copy["auth"] = {"$ref": "scopes/agency/public-access"}
    _write_json(path.parent / "tables" / "first.json", table)
    _write_json(path.parent / "tables" / "copy.json", copy)
    beta["versions"]["v2"] = {"status": "stable", "tables": [deepcopy(copy)]}
    beta["versions"]["v3"] = {"status": "stable", "tables": [{"$ref": "tables/first"}]}
    beta["versions"]["v4"] = {"status": "stable", "tables": [{"$ref": "tables/copy"}]}
    minor = deepcopy(table)
    minor["version"] = "1.1.0"
    beta["versions"]["v5"] = {"status": "stable", "tables": [minor]}
    _write_json(path, beta)
    _write_json(
        tmp_path / "datasets" / "unused" / "dataset.json",
        _dataset("unused", [deepcopy(table)]),
    )

    graph = JsonGraphRepository(tmp_path).materialize()

    versions = graph.get_dataset("beta").versions
    canonical = versions[0].tables[0]
    assert all(version.tables[0] is canonical for version in versions[:4])
    assert versions[4].tables[0] is not canonical
    assert str(versions[4].tables[0].version) == "1.1.0"
    assert graph.get_dataset("unused").tables[0] is not canonical


def test_composite_identifiers_do_not_create_storage_fields_in_catalog(tmp_path):
    _repository(tmp_path)
    table = _table("places", {"sequence": {"type": "integer"}})
    table["schema"]["properties"].pop("id")
    table["schema"]["properties"]["identification"] = {"type": "string"}
    table["schema"]["identifier"] = ["identification", "sequence"]
    table["schema"]["required"] = ["identification", "sequence"]
    table["schema"]["display"] = "id"
    table["temporal"] = {"identifier": "sequence", "dimensions": {}}
    _write_json(
        tmp_path / "datasets" / "beta" / "dataset.json",
        _dataset("beta", [table]),
    )

    graph = JsonGraphRepository(tmp_path).materialize()
    restored = materialize_catalog(project_graph(graph))
    places = restored.get_dataset("beta").tables[0]

    assert places.identifier == ["identification", "sequence"]
    assert [field.id for field in places.fields] == ["sequence", "identification"]
    assert all(field.faker is None for field in places.fields)
    assert places.display_field is None
    assert places.display_identifier


def test_catalog_projection_and_materialization_detach_mutable_annotations(tmp_path):
    _repository(tmp_path)
    path = tmp_path / "datasets" / "alpha" / "dataset.json"
    data = json.loads(path.read_text())
    data["metadata"] = {"lineage": ["source"]}
    _write_json(path, data)
    graph = JsonGraphRepository(tmp_path).materialize()
    catalog = project_graph(graph)

    catalog.datasets["alpha"]["dataset"]["metadata"]["lineage"].append("projection")

    assert graph.get_dataset("alpha").metadata == {"lineage": ["source"]}
    restored = materialize_catalog(catalog)
    catalog.datasets["alpha"]["dataset"]["metadata"]["lineage"].append("later")
    assert restored.get_dataset("alpha").metadata == {"lineage": ["source", "projection"]}
