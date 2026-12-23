from __future__ import annotations

import pytest
from geoalchemy2 import Geometry
from sqlalchemy import MetaData, Numeric

from schematools.db.layout import Deployment, plan_layout
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    Graph,
    SemVer,
    Table,
)
from schematools.factories import index_factory, tables_factory, views_factory
from schematools.projection_inputs import legacy_projection_inputs


def test_through_col_creation(brk_schema, verblijfsobjecten_schema):
    """Relation attributes remain stored alongside the composite foreign keys."""
    tables = tables_factory(brk_schema)
    for name in [
        "stukdelen_isBronVoorAantekeningKadastraalObject",
        "aantekeningenrechten_heeftBetrokkenPersoon",
    ]:
        assert {"begin_geldigheid", "eind_geldigheid"} < {c.name for c in tables[name].columns}


def test_views_factory(aardgasverbruik_schema):
    tables = tables_factory(aardgasverbruik_schema)
    views = views_factory(aardgasverbruik_schema, tables)
    for name in ["mraLiander", "mraStatistiekenPcranges", "aardgasverbruik"]:
        assert name in views


def test_views_factory_raises_on_mismatched_table_names(aardgasverbruik_schema):
    with pytest.raises(ValueError, match="mismatch"):
        views_factory(aardgasverbruik_schema, {})


def test_table_name_override_only_applies_to_requested_version():
    dataset = Dataset("survey", default_version_id="v1")
    tables = []
    for version, table_version in (("v1", "1.0.0"), ("v2", "2.0.0")):
        table = Table("items", dataset=dataset, version=SemVer(table_version))
        key = Field("id", table=table, type="integer/autoincrement", required=True)
        name = Field("name", table=table)
        fields = [key, name]
        if version == "v2":
            fields.append(Field("status", table=table))
        table.fields = tuple(fields)
        table.identifier_fields = (key,)
        tables.append(DatasetVersion(version, (table,), dataset=dataset))
    dataset.versions = tuple(tables)

    result = tables_factory(
        dataset,
        db_table_names={"items": "custom_items"},
        version="v1",
    )["items"]

    assert result.name == "custom_items"
    assert {column.name for column in result.columns} == {"id", "name"}


@pytest.mark.parametrize(
    ("use_layout", "override"), [(False, False), (False, True), (True, False)]
)
def test_legacy_indexes_use_supplied_table_version(schema_loader, use_layout, override):
    schema = schema_loader.get_dataset_from_file("multiversionadd_updated.json")
    schema["versions"]["v2"]["tables"][0]["schema"]["properties"]["geometry"] = {
        "$ref": "https://geojson.org/schema/Point.json"
    }
    source = schema.get_version("v2").get_table_by_id("items")
    layout = plan_layout(legacy_projection_inputs(schema).graph) if use_layout else None
    metadata = MetaData()
    table_name = "custom_items" if override else None
    schema_name = "stage" if override else None
    table = tables_factory(
        schema,
        metadata,
        version="v2",
        db_table_names={"items": table_name} if override else None,
        db_schema_names={"items": schema_name} if override else None,
        layout=layout,
    )["items"]

    indexes = index_factory(
        source,
        metadata,
        db_table_name=table_name,
        db_schema_name=schema_name,
        layout=layout,
    )

    assert set(indexes) == {table.name}
    assert [
        (index.name, tuple(column.name for column in index.columns))
        for index in indexes[table.name]
    ] == [
        (f"{table.name}_identifier_idx", ("id",)),
        (f"{table.name}_geometry_idx", ("geometry",)),
    ]
    assert all(index.table is table for index in indexes[table.name])


def test_sqlalchemy_consumes_resolved_types_names_and_indexes_without_replanning():
    dataset = Dataset("survey", crs="EPSG:7415")
    table = Table("measurements", dataset=dataset, shortname_override="points")
    key = Field("id", table=table, type="integer/autoincrement", required=True)
    number = Field("measurement", table=table, type="number", multipleof=0.01)
    geometry = Field(
        "position",
        table=table,
        type="https://geojson.org/schema/Point.json",
        shortname_override="geo",
    )
    table.fields = (key, number, geometry)
    table.identifier_fields = (key,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    layout = plan_layout(
        Graph([dataset]),
        Deployment(
            database_schema="stage",
            table_names={("survey", "v1", "measurements"): "survey_points_v1_new"},
        ),
    )
    physical = layout.table("survey", "v1", "measurements")
    metadata = MetaData()
    sql_table = tables_factory(dataset, metadata, layout=layout)["measurements"]

    assert sql_table.info["projection"] is physical
    assert (sql_table.schema, sql_table.name) == ("stage", "survey_points_v1_new")
    assert str(sql_table.c.id.type) == "BIGINT"
    number_type = sql_table.c.measurement.type
    geometry_type = sql_table.c.geo.type
    assert isinstance(number_type, Numeric)
    assert isinstance(geometry_type, Geometry)
    assert (number_type.precision, number_type.scale) == (12, 2)
    assert (geometry_type.geometry_type, geometry_type.srid, geometry_type.dimension) == (
        "POINTZ",
        7415,
        3,
    )
    indexes = index_factory(physical, metadata, layout=layout)[sql_table.name]
    assert [(index.name, tuple(column.name for column in index.columns)) for index in indexes] == [
        ("survey_points_v1_new_identifier_idx", ("id",)),
        ("survey_points_v1_new_geo_idx", ("geo",)),
    ]
    assert not sql_table.foreign_keys
    assert not [
        item for item in sql_table.constraints if item.__class__.__name__ == "CheckConstraint"
    ]
    with pytest.raises(ValueError, match="overrides"):
        tables_factory(dataset, layout=layout, db_table_names={"measurements": "other"})
