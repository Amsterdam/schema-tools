import pytest

from schematools.db.layout import Deployment, plan_layout
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    FieldItems,
    Graph,
    RelationKind,
    Scope,
    SemVer,
    Table,
    TableRelation,
)


def test_layout_preserves_authored_identity_and_resolves_versioned_storage():
    dataset = Dataset("cityData")
    table = Table("longTable", dataset=dataset, shortname_override="short", version=SemVer("2"))
    code = Field("code", table=table, shortname_override="c", required=True)
    revision = Field("revision", table=table, type="integer", required=True)
    address = Field("address", table=table, type="object", shortname_override="addr")
    street = Field("streetName", table=table, parent_field=address)
    address.subfields = (street,)
    table.fields = (code, revision, address)
    table.identifier_fields = (code, revision)
    dataset.versions = (
        DatasetVersion("v1", (table,), dataset=dataset),
        DatasetVersion("v2", (table,), dataset=dataset),
    )
    graph = Graph([dataset])

    layout = plan_layout(graph)
    physical = layout.table("cityData", "v1", "longTable")

    assert physical is layout.table("cityData", "v2", "longTable")
    assert (physical.schema, physical.name) == ("public", "city_data_short_v2")
    assert [column.name for column in physical.columns] == [
        "id",
        "c",
        "revision",
        "addr_street_name",
    ]
    assert physical.column("addr_street_name").origin.field is street
    assert physical.column("id").origin.field is None
    assert physical.column("id").origin.table is table
    assert physical.column("id").origin.purpose == "composite-key"
    assert physical.column("id").paths == (("code",), ("revision",))
    assert physical.column("id").encoding == "join"
    assert physical.column("addr_street_name").paths == (("address", "streetName"),)
    assert physical.primary_key.name == "id"
    assert table.fields == (code, revision, address)

    staging = plan_layout(
        graph,
        Deployment(
            database_schema="stage",
            table_names={
                ("cityData", version, "longTable"): "city_data_short_v2_new"
                for version in ("v1", "v2")
            },
        ),
    )
    staged = staging.table("cityData", "v1", "longTable")
    assert (staged.schema, staged.name) == ("stage", "city_data_short_v2_new")
    with pytest.raises(LookupError, match="missing"):
        layout.table("cityData", "v1", "missing")


def test_nested_tables_keep_authored_origins():
    dataset = Dataset("bag")
    table = Table("standplaatsen", dataset=dataset, shortname_override="stand")
    code = Field("identificatie", table=table, shortname_override="ident", required=True)
    revision = Field("volgnummer", table=table, type="integer", required=True)
    table.identifier_fields = (code, revision)
    nested = Field(
        "gebruiksdoel",
        table=table,
        type="array",
        items=FieldItems(type="object"),
        shortname_override="doel",
    )
    value = Field("omschrijving", table=table, parent_field=nested, shortname_override="oms")
    nested.subfields = (value,)
    table.fields = (code, revision, nested)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    graph = Graph([dataset])

    layout = plan_layout(graph)
    child = layout.table("bag", "v1", "standplaatsen_gebruiksdoel")
    assert child.name == "bag_stand_doel_v1"
    assert child.origin.field is nested
    assert child.origin.table is table
    assert child.origin.purpose == "nested"
    assert child.column("oms").origin.field is value
    assert child.column("parent_id").origin.purpose == "parent"
    assert child.primary_key.name == "id"
    assert {physical.id for physical in layout.tables} == {
        "standplaatsen",
        "standplaatsen_gebruiksdoel",
    }
    overridden = plan_layout(
        graph,
        Deployment(
            table_names={
                ("bag", "v1", "standplaatsen"): "staged_stand",
                ("bag", "v1", "standplaatsen_gebruiksdoel"): "staged_doel",
            },
            schema_names={("bag", "v1", "standplaatsen"): "staging"},
        ),
    )
    assert overridden.table("bag", "v1", "standplaatsen").name == "staged_stand"
    inherited = overridden.table("bag", "v1", "standplaatsen_gebruiksdoel")
    assert (inherited.schema, inherited.name) == ("staging", "staged_doel")


def test_generated_tables_keep_origins_and_index_metadata():
    dataset = Dataset("bag")
    table = Table("standplaatsen", dataset=dataset, shortname_override="stand")
    code = Field("identificatie", table=table, shortname_override="ident", required=True)
    revision = Field("volgnummer", table=table, type="integer", required=True)
    table.identifier_fields = (code, revision)
    nested = Field(
        "gebruiksdoel",
        table=table,
        type="array",
        items=FieldItems(type="object"),
        shortname_override="doel",
    )
    value = Field("omschrijving", table=table, parent_field=nested, shortname_override="oms")
    nested.subfields = (value,)
    links = Field(
        "onderdelen",
        table=table,
        type="array",
        items=FieldItems(type="object"),
        relation=TableRelation(table, RelationKind.MANY_TO_MANY),
    )
    link_code = Field("identificatie", table=table, parent_field=links)
    link_revision = Field("volgnummer", table=table, parent_field=links, type="integer")
    links.subfields = (link_code, link_revision)
    table.fields = (code, revision, nested, links)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    graph = Graph([dataset])

    layout = plan_layout(
        graph,
        Deployment(table_names={("bag", "v1", "standplaatsen"): "bag_stand_v1_new"}),
    )
    child = layout.table("bag", "v1", "standplaatsen_gebruiksdoel")
    through = layout.table("bag", "v1", "standplaatsen_onderdelen")
    assert child.name == "bag_stand_doel_v1_new"
    assert child.origin.field is nested
    assert child.origin.purpose == "nested"
    assert child.column("oms").origin.field is value
    assert child.column("parent_id").paths == (("parent",),)
    assert [column.name for column in through.columns] == [
        "id",
        "stand_id",
        "stand_identificatie",
        "stand_volgnummer",
        "onderdelen_id",
        "onderdelen_identificatie",
        "onderdelen_volgnummer",
    ]
    assert [index.columns for index in through.indexes] == [
        ("id",),
        ("stand_id",),
        ("onderdelen_id",),
    ]
    assert through.column("stand_id").paths == (
        ("standplaatsen", "identificatie"),
        ("standplaatsen", "volgnummer"),
    )
    assert through.column("stand_id").encoding == "join"
    overridden = plan_layout(
        graph,
        Deployment(
            table_names={("bag", "v1", "standplaatsen"): "bag_stand_v1_new"},
            schema_names={("bag", "v1", "standplaatsen"): "staging"},
        ),
    )
    inherited = overridden.table("bag", "v1", "standplaatsen_gebruiksdoel")
    assert (inherited.schema, inherited.name) == ("staging", "bag_stand_doel_v1_new")
def test_nested_table_columns_flatten_nested_objects_and_composite_relations():
    dataset = Dataset("addresses")
    table = Table("places", dataset=dataset)
    key = Field("id", table=table)
    table.identifier_fields = (key,)

    nested = Field(
        "items",
        table=table,
        type="array",
        items=FieldItems(type="object"),
    )
    address = Field("address", table=table, type="object", parent_field=nested)
    street = Field("street", table=table, parent_field=address)
    address.subfields = (street,)

    target = Table("codes", dataset=dataset)
    part_a = Field("part_a", table=target)
    part_b = Field("part_b", table=target)
    target.fields = (part_a, part_b)
    target.identifier_fields = (part_a, part_b)

    relation = Field("code", table=table, type="object", parent_field=nested)
    relation.relation = TableRelation(target, RelationKind.ONE_TO_ONE)
    relation.subfields = (
        Field("part_a", table=table, parent_field=relation),
        Field("part_b", table=table, parent_field=relation),
    )
    nested.subfields = (address, relation)
    table.fields = (key, nested)
    dataset.versions = (DatasetVersion("v1", (table, target), dataset=dataset),)

    child = plan_layout(Graph([dataset])).table("addresses", "v1", "places_items")

    assert [column.name for column in child.columns] == [
        "id",
        "parent_id",
        "address_street",
        "code_id",
        "code_part_a",
        "code_part_b",
    ]
    assert child.column("address_street").origin.field is street
    assert child.column("code_part_a").origin.field is relation.subfields[0]


def test_distinct_authored_tables_cannot_share_a_physical_name():
    dataset = Dataset("city")
    tables = []
    for table_id in ("addresses", "locations"):
        table = Table(table_id, dataset=dataset, shortname_override="shared")
        key = Field("id", table=table)
        table.fields = (key,)
        table.identifier_fields = (key,)
        tables.append(table)
    dataset.versions = (DatasetVersion("v1", tuple(tables), dataset=dataset),)

    with pytest.raises(ValueError, match="Physical table name collision"):
        plan_layout(Graph([dataset]))


def test_layout_resolves_geometry_columns_for_catalog_metadata():
    dataset = Dataset("measurements", crs="EPSG:7415")
    table = Table("points", dataset=dataset)
    key = Field("id", table=table, required=True)
    geometry = Field(
        "position",
        table=table,
        type="https://geojson.org/schema/Point.json",
        shortname_override="geo",
    )
    table.fields = (key, geometry)
    table.identifier_fields = (key,)
    table.main_geometry_field = geometry
    table.display_field = key
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)

    physical = plan_layout(Graph([dataset])).table(dataset.id, "v1", table.id)
    assert physical.field_column(table.main_geometry_field).name == "geo"
    assert physical.column("geo").type == "https://geojson.org/schema/Point.json"
    assert physical.field_column(table.display_field) is physical.primary_key


def test_version_bindings_preserve_origins_for_shared_storage():
    dataset = Dataset("city")
    tables = []
    for _version in ("v1", "v2"):
        table = Table("points", dataset=dataset)
        key = Field("id", table=table)
        table.identifier_fields = (key,)
        table.fields = (key,)
        tables.append(table)
    child = Field("notes", table=tables[1], type="array", items=FieldItems(type="object"))
    child.subfields = (Field("text", table=tables[1], parent_field=child),)
    tables[1].fields += (child,)
    dataset.versions = tuple(
        DatasetVersion(version, (table,), dataset=dataset)
        for version, table in zip(("v1", "v2"), tables, strict=True)
    )
    layout = plan_layout(Graph([dataset]))
    physical = layout.table("city", "v1", "points")
    assert physical is layout.table("city", "v2", "points")
    assert layout.origin("city", "v2", "points").table is tables[1]
    assert physical.field_column(tables[1].fields[0]).name == "id"
    assert set(layout.version("city", "v1")) == {"points"}
    assert set(layout.version("city", "v2")) == {"points", "points_notes"}
    assert layout.dataset_tables("city") == (
        physical,
        layout.table("city", "v2", "points_notes"),
    )
    assert layout.origin("city", "v2", "points_notes").field is child

    tables[1].fields[0].type = "integer"
    with pytest.raises(ValueError, match="Conflicting layouts"):
        plan_layout(Graph([dataset]))


def test_dataset_tables_deduplicate_shared_bindings_without_merging_schemas():
    datasets = [Dataset("city"), Dataset("other")]
    for dataset in datasets:
        table = Table("points", dataset=dataset)
        key = Field("id", table=table)
        table.fields = (key,)
        table.identifier_fields = (key,)
        dataset.versions = tuple(
            DatasetVersion(version, (table,), dataset=dataset)
            for version in ("v1", "v2", "v3")
        )
    layout = plan_layout(
        Graph(datasets),
        Deployment(schema_names={("city", "v2", "points"): "stage"}),
    )

    assert layout.dataset_tables("city") == (
        layout.table("city", "v1", "points"),
        layout.table("city", "v2", "points"),
    )
    assert layout.table("city", "v1", "points") is layout.table("city", "v3", "points")


@pytest.mark.parametrize(
    ("first_items", "second_items", "conflicts"),
    [
        (FieldItems(type="string"), FieldItems(type="integer"), True),
        (FieldItems(), FieldItems(type="string"), False),
        (
            FieldItems(type="string", format="date"),
            FieldItems(type="string"),
            True,
        ),
    ],
)
def test_shared_array_layout_compares_effective_item_types(first_items, second_items, conflicts):
    dataset = Dataset("city")
    tables = []
    for items in (first_items, second_items):
        table = Table("points", dataset=dataset)
        key = Field("id", table=table)
        values = Field("values", table=table, type="array", items=items)
        table.fields = (key, values)
        table.identifier_fields = (key,)
        tables.append(table)
    dataset.versions = tuple(
        DatasetVersion(version, (table,), dataset=dataset)
        for version, table in zip(("v1", "v2"), tables, strict=True)
    )

    if conflicts:
        with pytest.raises(ValueError, match="Conflicting layouts"):
            plan_layout(Graph([dataset]))
    else:
        layout = plan_layout(Graph([dataset]))
        assert layout.table("city", "v1", "points") is layout.table("city", "v2", "points")


def test_scope_changes_do_not_change_physical_layout():
    dataset = Dataset("city")
    table = Table("places", dataset=dataset)
    key = Field("id", table=table)
    value = Field("name", table=table)
    table.fields = (key, value)
    table.identifier_fields = (key,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)

    before = plan_layout(Graph([dataset]))
    dataset.scopes = frozenset({Scope("CITY/READ")})
    table.scopes = frozenset({Scope("CITY/TABLE")})
    value.scopes = frozenset({Scope("CITY/FIELD")})
    after = plan_layout(Graph([dataset]))

    assert [
        (binding, physical.schema, physical.name, tuple(column.name for column in physical.columns))
        for binding, physical in before.bindings.items()
    ] == [
        (binding, physical.schema, physical.name, tuple(column.name for column in physical.columns))
        for binding, physical in after.bindings.items()
    ]


def test_through_layout_keeps_composite_origins_and_types():
    dataset = Dataset("bag")
    table = Table("objects", dataset=dataset, shortname_override="obj")
    code = Field("code", table=table, shortname_override="c")
    revision = Field("revision", table=table, type="integer")
    links = Field(
        "links",
        table=table,
        type="array",
        items=FieldItems(type="object"),
        relation=TableRelation(table, RelationKind.MANY_TO_MANY),
    )
    links.subfields = (
        Field("code", table=table, parent_field=links, shortname_override="c"),
        Field("revision", table=table, parent_field=links, type="integer"),
    )
    table.fields = (code, revision, links)
    table.identifier_fields = (code, revision)
    dataset.versions = (
        DatasetVersion("v1", (table,), dataset=dataset),
        DatasetVersion("v2", (table,), dataset=dataset),
    )

    layout = plan_layout(Graph([dataset]))
    through = layout.table("bag", "v1", "objects_links")

    assert through is layout.table("bag", "v2", "objects_links")
    assert through.origin.table is table and through.origin.field is links
    assert [column.name for column in through.columns] == [
        "id",
        "obj_id",
        "obj_code",
        "obj_revision",
        "links_id",
        "links_c",
        "links_revision",
    ]
    assert through.column("obj_id").type == "object"
    assert through.column("obj_id").relationship.target is table
    assert through.column("links_revision").type == "integer"
