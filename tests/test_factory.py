from __future__ import annotations

from geoalchemy2 import Geometry
from sqlalchemy import MetaData, Numeric

from schematools.db.layout import Deployment, plan_layout
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    Graph,
    Table,
)
from schematools.factories import tables_factory


def test_through_col_creation(brk_schema, verblijfsobjecten_schema):
    """Relation attributes remain stored alongside the composite foreign keys."""
    tables = tables_factory(brk_schema)
    for name in [
        "stukdelen_isBronVoorAantekeningKadastraalObject",
        "aantekeningenrechten_heeftBetrokkenPersoon",
    ]:
        assert {"begin_geldigheid", "eind_geldigheid"} < {c.name for c in tables[name].columns}


def test_sqlalchemy_consumes_resolved_types_and_names_without_replanning():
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
    assert not sql_table.foreign_keys
    assert not [
        item for item in sql_table.constraints if item.__class__.__name__ == "CheckConstraint"
    ]
