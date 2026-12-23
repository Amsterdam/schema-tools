from __future__ import annotations

import pytest
from django.contrib.gis.db import models
from django.db import IntegrityError, connection
from django.db.models.base import ModelBase
from django.db.models.fields import DateTimeField

from schematools.contrib.django.db import create_tables
from schematools.contrib.django.factories import DjangoModelFactory, model_mocker_factory
from schematools.contrib.django.models import (
    Dataset,
    DatasetTable,
    DatasetVersion,
    DynamicModel,
    LooseRelationField,
    LooseRelationManyToManyField,
)
from schematools.db.layout import Deployment, plan_layout
from schematools.domain.graph.objects import (
    AdditionalRelation,
    Field,
    FieldItems,
    Graph,
    RelationKind,
    Table,
    TableRelation,
)
from schematools.domain.graph.objects import (
    Dataset as GraphDataset,
)
from schematools.domain.graph.objects import (
    DatasetVersion as GraphVersion,
)
from schematools.factories import tables_factory
from schematools.types import DatasetVersionSchema


def test_graph_models_share_storage_but_keep_authored_orm_names():
    dataset = GraphDataset("city")
    areas = Table("areas", dataset=dataset, shortname_override="a")
    code = Field("codePart", table=areas, shortname_override="c")
    revision = Field("revision", table=areas, type="integer")
    areas.fields = (code, revision)
    areas.identifier_fields = (code, revision)
    assets = Table("assets", dataset=dataset, shortname_override="ast")
    key = Field("id", table=assets, type="integer/autoincrement")
    reference = Field("areaRef", table=assets, type="object", shortname_override="ar")
    reference.subfields = (
        Field("codePart", table=assets, parent_field=reference),
        Field("revision", table=assets, parent_field=reference, type="integer"),
    )
    reverse = AdditionalRelation("assetItems", areas, assets, reference, related_dataset=dataset)
    reference.relation = TableRelation(areas, RelationKind.ONE_TO_MANY, (code, revision), reverse)
    links = Field(
        "regions",
        table=assets,
        type="array",
        items=FieldItems(type="object"),
        shortname_override="rs",
    )
    links.subfields = tuple(
        Field(field.id, table=assets, parent_field=links, type=field.type)
        for field in areas.fields
    )
    links.relation = TableRelation(areas, RelationKind.MANY_TO_MANY, (code, revision))
    assets.fields = (key, reference, links)
    assets.identifier_fields = (key,)
    dataset.versions = tuple(
        GraphVersion(version, (areas, assets), dataset=dataset) for version in ("v1", "v2")
    )
    layout = plan_layout(
        Graph([dataset]),
        Deployment(
            database_schema="stage",
            table_names={
                ("city", "v1", "areas"): "city_a_v1_new",
                ("city", "v1", "assets"): "city_ast_v1_new",
                ("city", "v2", "areas"): "city_a_v1_new",
                ("city", "v2", "assets"): "city_ast_v1_new",
            },
        ),
    )

    generated = {
        model._meta.model_name: model
        for model in DjangoModelFactory(dataset, layout=layout).build_models()
    }
    area = generated["areas"]
    asset = generated["assets"]
    fk = asset._meta.get_field("area_ref")
    assert (fk.name, fk.attname, fk.column, fk.deconstruct()[3]["to_fields"]) == (
        "area_ref",
        "area_ref_id",
        "ar_id",
        ["code_part", "revision"],
    )
    assert area._meta.ordering == ["code_part", "revision"]
    assert area._meta.constraints[0].name == "city_v2_a_v1_id_not_contains_slash"
    assert area._meta.get_field("asset_items").related_model is asset
    assert asset._meta.get_field("regions").remote_field.through_fields == ["assets", "regions"]
    through = generated["assets_regions"]
    assert through._meta.get_field("assets").column == "ast_id"
    assert isinstance(through._meta.get_field("assets").target_field, models.AutoField)
    sql_table = tables_factory(dataset, layout=layout)["assets_regions"]
    assert sql_table.info["projection"] is through._projection
    assert (sql_table.schema, sql_table.name) == ("stage", "city_ast_rs_v1_new")
    assert through._meta.db_table == '"stage"."city_ast_rs_v1_new"'
    mocker = model_mocker_factory(dataset, areas, layout=layout)
    mocked = mocker.build(code_part="A", revision=2)
    assert (mocked.id, mocked.code_part, mocked.revision) == ("A.2", "A", 2)
    assert areas.fields == (code, revision)


def test_through_reverse_accessors_keep_source_versions_distinct():
    target_dataset = GraphDataset("regions")
    target = Table("areas", dataset=target_dataset)
    target_key = Field("id", table=target, type="integer/autoincrement")
    target.fields = target.identifier_fields = (target_key,)
    target_dataset.versions = (GraphVersion("v1", (target,), dataset=target_dataset),)
    dataset = GraphDataset("city")
    table = Table("assets", dataset=dataset)
    key = Field("id", table=table, type="integer/autoincrement")
    links = Field("regions", table=table, type="array", items=FieldItems(type="string"))
    links.relation = TableRelation(target, RelationKind.MANY_TO_MANY, (target_key,))
    table.fields = (key, links)
    table.identifier_fields = (key,)
    dataset.versions = tuple(
        GraphVersion(version, (table,), dataset=dataset) for version in ("v1", "v2")
    )
    layout = plan_layout(Graph([dataset, target_dataset]))
    target_model = DjangoModelFactory(target_dataset, layout=layout).build_models()[0]
    through_models = [
        model
        for model in DjangoModelFactory(dataset, layout=layout).build_models()
        if model._meta.model_name == "assets_regions"
    ]
    accessors = [
        model._meta.get_field("regions").remote_field.get_accessor_name()
        for model in through_models
    ]

    assert len(set(accessors)) == 2
    for model, accessor in zip(through_models, accessors, strict=True):
        assert getattr(target_model(pk=1), accessor).model is model


def test_nested_table_fields_keep_parent_object_prefixes():
    dataset = GraphDataset("addresses")
    table = Table("addresses", dataset=dataset)
    key = Field("id", table=table, type="integer/autoincrement", required=True)
    records = Field(
        "records",
        table=table,
        type="array",
        items=FieldItems(type="object"),
    )
    home = Field("home", table=table, parent_field=records, type="object")
    home.subfields = (Field("street", table=table, parent_field=home),)
    office = Field("office", table=table, parent_field=records, type="object")
    office.subfields = (Field("street", table=table, parent_field=office),)
    records.subfields = (home, office)
    table.fields = (key, records)
    table.identifier_fields = (key,)
    dataset.versions = (GraphVersion("v1", (table,), dataset=dataset),)
    layout = plan_layout(Graph([dataset]))
    physical = layout.table("addresses", "v1", "addresses_records")

    model = DjangoModelFactory(dataset, layout=layout).build_model(physical)

    assert model._meta.get_field("home_street").column == "home_street"
    assert model._meta.get_field("office_street").column == "office_street"


def test_django_factory_maps_schema_types_to_django_fields():
    dataset = GraphDataset("measurements", crs="EPSG:7415")
    table = Table("points", dataset=dataset)
    key = Field("id", table=table, type="integer/autoincrement", required=True)
    amount = Field("amount", table=table, type="number", multipleof=0.01)
    geometry = Field("position", table=table, type="https://geojson.org/schema/Point.json")
    table.fields = (key, amount, geometry)
    table.identifier_fields = (key,)
    dataset.versions = (GraphVersion("v1", (table,), dataset=dataset),)

    model = DjangoModelFactory(dataset).build_model(table)

    assert isinstance(model._meta.pk, models.AutoField)
    assert isinstance(model._meta.get_field("amount"), models.FloatField)
    assert model._meta.get_field("position").dim == 3


class TestDjangoModelFactory:
    @pytest.mark.django_db
    def test_model_factory_fields(self, afval_dataset) -> None:
        """Prove that the fields from the schema will be generated"""
        table = afval_dataset.schema.tables[0]
        factory = DjangoModelFactory(afval_dataset)
        model_cls = factory.build_model(table)
        meta = model_cls._meta
        assert meta.verbose_name == "Containers title"
        assert {f.name for f in meta.get_fields()} == {
            "id",
            "cluster",
            "serienummer",
            "eigenaar_naam",
            "datum_creatie",
            "datum_leegmaken",
            "geometry",
            "kortenaam",
        }
        assert meta.get_field("id").primary_key

        assert isinstance(meta.get_field("cluster_id"), models.ForeignKey)
        assert isinstance(meta.get_field("eigenaar_naam"), models.CharField)
        assert isinstance(meta.get_field("datum_creatie"), models.DateField)
        assert isinstance(meta.get_field("datum_leegmaken"), models.DateTimeField)
        geo_field = meta.get_field("geometry")
        assert geo_field.srid == 28992
        assert geo_field.db_index
        assert meta.app_label == f"{afval_dataset.schema.id}_{afval_dataset.default_version}"

        assert meta.get_field("eigenaar_naam").verbose_name == "Naam eigenaar"

        table_with_id_as_string = afval_dataset.schema.tables[1]
        model_cls = factory.build_model(table_with_id_as_string)
        meta = model_cls._meta
        assert meta.get_field("id").primary_key
        assert isinstance(meta.get_field("id"), models.CharField)

    @pytest.mark.django_db
    def test_model_factory_table_name_no_versions(self, afval_dataset):
        """Prove that relations between models can be resolved"""
        factory = DjangoModelFactory(afval_dataset)
        models = {cls._meta.model_name: cls for cls in factory.build_models()}
        Containers = models["containers"]
        assert Containers._meta.db_table == "afvalwegingen_containers_v1"

    @pytest.mark.django_db
    def test_model_factory_table_name_default_version(self, afval_schema):
        """Prove that default dataset gets no version in table name"""
        afval_schema.data["default_version"] = "1.0.1"
        afval_schema.data["version"] = "1.0.1"
        afval_dataset = Dataset.create_for_schema(afval_schema)
        factory = DjangoModelFactory(afval_dataset)
        models = {cls._meta.model_name: cls for cls in factory.build_models()}
        assert "containers" in models
        assert "containers_1_0_1" not in models
        Containers = models["containers"]
        assert Containers._meta.db_table == "afvalwegingen_containers_v1"

    @pytest.mark.django_db
    def test_model_factory_versioned_tables(self, metaschemav3_dataset):
        """Prove that versioned tables can be created"""
        factory = DjangoModelFactory(metaschemav3_dataset)
        models = factory.build_models()
        table_names = [cls._meta.db_table for cls in models]
        assert table_names == ["metaschema_3_table_v0", "metaschema_3_table_v1"]
        for model in models:
            version = model._dataset_versions[0]
            expected = metaschemav3_dataset.schema.get_version(version).get_table_by_id("table")
            assert model.table_schema() is expected

    @pytest.mark.django_db
    def test_model_factory_relations(self, afval_dataset):
        """Prove that relations between models can be resolved"""
        factory = DjangoModelFactory(afval_dataset)
        models = {cls._meta.model_name: cls for cls in factory.build_models()}
        cluster_fk = models["containers"]._meta.get_field("cluster")
        # Cannot compare using identity for dynamically generated classes
        assert cluster_fk.related_model._table_schema.id == models["clusters"]._table_schema.id

    @pytest.mark.django_db
    def test_model_factory_n_m_relations(self, gebieden_dataset, meetbouten_dataset):
        """Prove that n-m relations between models can be resolved"""
        factory = DjangoModelFactory(meetbouten_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        nm_ref = model_dict["metingen"]._meta.get_field("refereertaanreferentiepunten")
        assert isinstance(nm_ref, models.ManyToManyField)

    @pytest.mark.django_db
    def test_model_factory_pk_with_relation(self, aardgasverbruik_dataset):
        """Prove that primary keys with relations are supported."""
        create_tables(aardgasverbruik_dataset)
        factory = DjangoModelFactory(aardgasverbruik_dataset)
        MraLiander, PostcodeRangeModel, _ = factory.build_models()
        pk_field = PostcodeRangeModel._meta.pk
        assert isinstance(pk_field, models.OneToOneField)
        assert pk_field.db_column == "id"

        PostcodeRangeModel.objects.create(
            id_id="foobar",  # needs raw instance, must be mraLiander model otherwise.
            gemiddeld_verbruik=200,
        )
        # Prove that the actual database does use the "id" column:
        with connection.cursor() as cursor:
            cursor.execute("SELECT * FROM aardgasverbruik_mra_statistieken_pcranges_v1")
            rows = dictfetchall(cursor)
        assert rows == [{"id": "foobar", "gemiddeld_verbruik": 200}]

        instance = PostcodeRangeModel.objects.get(
            id="foobar"
        )  # new instance, no refresh_from_db()!
        assert (
            instance.id_id == "foobar"
        )  # read Django added "attname" attribute for raw data access
        with pytest.raises(MraLiander.DoesNotExist):
            assert instance.id  # Read OneToOneField descriptor that accesses the model value.

    @pytest.mark.django_db
    def test_model_factory_sub_objects(self, parkeervakken_dataset):
        """Prove that subobjects between models lead to extra child model"""
        factory = DjangoModelFactory(parkeervakken_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        assert "parkeervakken_regimes" in model_dict

        fields_dict = {f.name: f for f in model_dict["parkeervakken_regimes"]._meta.fields}
        assert "parent" in fields_dict
        assert isinstance(fields_dict["parent"], models.ForeignKey)

    @pytest.mark.django_db
    def test_model_factory_sub_objects_for_shortened_names(
        self, verblijfsobjecten_dataset, hr_dataset
    ):
        """Prove that subobjects also work for shortened names in the schema"""
        factory = DjangoModelFactory(hr_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}

        # XXX Change: one field is now nested, the other is changed to a relation
        # Check a relation where the fieldname is intact and one where fieldname is shortened
        model = model_dict[
            "maatschappelijkeactiviteiten_heeft_sbi_activiteiten_voor_maatschappelijke_activiteit"
        ]
        fields_dict = {f.name: f for f in model._meta.fields}

        # Field is nested, should have a parent field
        assert isinstance(fields_dict["parent"], models.ForeignKey)

        model = model_dict["maatschappelijkeactiviteiten_heeft_sbi_activiteiten_voor_onderneming"]
        fields_dict = {f.name: f for f in model._meta.fields}

        # Field is a related, should have 2 FKs to both sides of the relation
        assert isinstance(fields_dict["maatschappelijkeactiviteiten"], models.ForeignKey)
        assert fields_dict["maatschappelijkeactiviteiten"].db_column == "activiteiten_id"

        heeft_sbi_voor_activiteit_voor_onder = fields_dict[
            "heeft_sbi_activiteiten_voor_onderneming"
        ]
        assert isinstance(heeft_sbi_voor_activiteit_voor_onder, models.ForeignKey)
        assert heeft_sbi_voor_activiteit_voor_onder.db_column == "sbi_voor_activiteit_id"

    @pytest.mark.django_db
    def test_model_factory_temporary_1_n_relation(self, ggwgebieden_dataset):
        """Prove that extra relation fields are added to temporary relation"""
        factory = DjangoModelFactory(ggwgebieden_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        related_temporary_fields = {
            "ligtinstadsdeel_identificatie",
            "ligtinstadsdeel_volgnummer",
        }
        model_fields = {f.name for f in model_dict["ggwgebieden"]._meta.fields}
        assert model_fields > related_temporary_fields

    @pytest.mark.django_db
    def test_model_factory_temporary_n_m_relation(self, ggwgebieden_dataset):
        """Prove that through table is created for n_m relation"""
        factory = DjangoModelFactory(ggwgebieden_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        # The through table is created
        through_table_name = "ggwgebieden_bestaatuitbuurten"
        assert through_table_name in model_dict

        # Through table has refs to both 'sides' and extra fields for the relation
        through_table_field_names = {
            "ggwgebieden",
            "bestaatuitbuurten",
            "bestaatuitbuurten_identificatie",
            "bestaatuitbuurten_volgnummer",
        }
        fields_dict = {f.name: f for f in model_dict[through_table_name]._meta.fields}

        assert set(fields_dict.keys()) > through_table_field_names
        for field_name in ("ggwgebieden", "bestaatuitbuurten"):
            assert isinstance(fields_dict[field_name], models.ForeignKey)

    @pytest.mark.django_db
    def test_model_factory_loose_relations(self, meldingen_dataset, gebieden_dataset):
        """Prove that a loose relation is created when column
        is part of relation definition (<dataset>:<table>:column)
        """
        factory = DjangoModelFactory(meldingen_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        model_cls = model_dict["statistieken"]
        meta = model_cls._meta
        assert isinstance(meta.get_field("buurt"), LooseRelationField)

    @pytest.mark.django_db
    def test_model_factory_loose_relations_n_m_temporeel(
        self, woningbouwplannen_dataset, gebieden_dataset
    ):
        """Prove that a loose relation is created when column
        is part of relation definition (<dataset>:<table>:column)
        and that the intermediate model contains the correct references to both
        associated tables.

        Loose m2m relations defined with an array of scalars or an array of
        single-property-objects generate the same output.
        """
        factory = DjangoModelFactory(woningbouwplannen_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        model_cls = model_dict["woningbouwplan"]
        meta = model_cls._meta
        buurten_field = meta.get_field("buurten")
        intermediate_table = buurten_field.remote_field.through
        assert isinstance(buurten_field, LooseRelationManyToManyField)
        assert isinstance(intermediate_table, ModelBase)

        assert {x.name for x in intermediate_table._meta.get_fields()} == {
            "buurten",
            "id",
            "woningbouwplan",
        }

        buurten_as_scalar_field = meta.get_field("buurten_as_scalar")
        intermediate_table = buurten_as_scalar_field.remote_field.through
        assert isinstance(buurten_as_scalar_field, LooseRelationManyToManyField)
        assert isinstance(buurten_as_scalar_field.remote_field.through, ModelBase)

        assert {x.name for x in intermediate_table._meta.get_fields()} == {
            "buurten_as_scalar",
            "id",
            "woningbouwplan",
        }

    @pytest.mark.django_db
    def test_table_shortname(self, verblijfsobjecten_dataset, hr_dataset):
        """Prove that the shortnames definition for tables
        are showing up in the Django db_table definitions.
        We changed the table name to 'activiteiten'.
        And used a shortname for a nested and for a relation field.
        """
        factory = DjangoModelFactory(hr_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        db_table_names = {
            "hr_activiteiten_v1",
            "hr_sbiactiviteiten_v1",
            "hr_activiteiten_sbi_maatschappelijk_v1",
            "hr_activiteiten_sbi_voor_activiteit_v1",
            "hr_activiteiten_verblijfsobjecten_v1",
            "hr_activiteiten_gevestigd_in_v1",
            "hr_activiteiten_wordt_uitgeoefend_in_commerciele_vestiging_v1",
        }

        assert db_table_names == {m._meta.db_table for m in model_dict.values()}

    @pytest.mark.django_db
    def test_column_shortnames_in_nm_throughtables(self, verblijfsobjecten_dataset, hr_dataset):
        """Prove that the shortnames definition for fields
        are showing up in the Django db_table definitions.
        We changed the table name to 'activiteiten'.
        And used a shortname for a nested and for a relation field.
        """
        factory = DjangoModelFactory(hr_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}

        db_colnames = {"activiteiten_id", "sbi_voor_activiteit_id"}
        model = model_dict["maatschappelijkeactiviteiten_heeft_sbi_activiteiten_voor_onderneming"]
        assert db_colnames == {f.db_column for f in model._meta.fields if f.db_column is not None}

    @pytest.mark.django_db
    def test_nested_objects_should_never_be_temporal(self, verblijfsobjecten_dataset):
        """Prove that a nested object is not marked as temporal."""
        factory = DjangoModelFactory(verblijfsobjecten_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}

        assert not model_dict["verblijfsobjecten_gebruiksdoel"].is_temporal()

    @pytest.mark.django_db
    def test_temporal_subfields_are_skipped(self, verblijfsobjecten_dataset):
        """Prove that relation subfields are skipped when they are temporal.

        Verblijfsobjecten has as `beginGeldigheid` that is a `date-time`.
        The `ligtInBuurt` FK also has a `beginGeldigheid` but field that is a `date`.
        This `ligtInBuurt.beginGeldigheid` should not be used for model creation.
        If it does, is will "mask" the original `beginGeldigheid` field, this
        leads to a wrong Django field model type.
        """
        factory = DjangoModelFactory(verblijfsobjecten_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}

        begin_geldigheid_field = model_dict["verblijfsobjecten"]._meta.get_field(
            "begin_geldigheid"
        )
        assert isinstance(begin_geldigheid_field, DateTimeField)

    @pytest.mark.django_db
    def test_non_composite_string_identifiers_use_slash_constraints(self, parkeervakken_dataset):
        create_tables(parkeervakken_dataset)
        factory = DjangoModelFactory(parkeervakken_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}

        model = model_dict["parkeervakken"]

        with pytest.raises(
            IntegrityError,
            match=(
                r'^new row for relation "parkeervakken_parkeervakken_v1" violates'
                r' check constraint "parkeervakken_v1_parkeervakken_v1_id_not_contains_slash".*'
            ),
        ):
            model.objects.create(id="forbidden/slash")

    @pytest.mark.django_db
    def test_model_factory_sub_object_is_flattened(self, kadastraleobjecten_dataset):
        """Prove that object type fields are 'flattened' in the model.

        The field `soortCultuurOnbebouwd` is an object field with subfields `code` and `omschrijving`.

        So, fields `soort_cultuur_onbebouwd_code`
            and `soort_cultuur_onbebouwd_omschrijving` should be generated.
        """
        factory = DjangoModelFactory(kadastraleobjecten_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        model_field_names = {f.name for f in model_dict["kadastraleobjecten"]._meta.fields}
        assert {
            "soort_cultuur_onbebouwd_code",
            "soort_cultuur_onbebouwd_omschrijving",
        } < model_field_names

    @pytest.mark.django_db
    def test_model_factory_sub_object_is_json(self, kadastraleobjecten_dataset):
        """Prove that object type fields are JSONField when `"format" = "json"`."""
        factory = DjangoModelFactory(kadastraleobjecten_dataset)
        model_dict = {cls._meta.model_name: cls for cls in factory.build_models()}
        model_fields = {f.name: f for f in model_dict["kadastraleobjecten"]._meta.fields}
        assert isinstance(model_fields["soort_grootte"], models.JSONField)


@pytest.mark.django_db
def test_dynamic_model_accessors_and_str_use_model_metadata(afval_dataset):
    factory = DjangoModelFactory(afval_dataset)
    model_cls = {cls._meta.model_name: cls for cls in factory.build_models()}["containers"]
    instance = model_cls(pk=12)

    display_field = model_cls.get_display_field()
    assert display_field is not None
    setattr(instance, display_field, "Shown value")

    assert str(instance) == "Shown value"
    assert model_cls.get_dataset() is afval_dataset
    assert model_cls.get_dataset_id() == afval_dataset.schema.id
    assert model_cls.get_dataset_path() == afval_dataset.path
    assert model_cls.get_dataset_schema() is afval_dataset.schema
    assert model_cls.table_schema() is model_cls._table_schema
    assert model_cls.get_table_id() == model_cls._table_schema.id
    assert model_cls.has_parent_table() is model_cls._table_schema.has_parent_table
    assert model_cls.has_display_field() is True
    assert model_cls.is_temporal() is model_cls._is_temporal


@pytest.mark.django_db
def test_dynamic_model_str_falls_back_without_display_field(afval_dataset):
    factory = DjangoModelFactory(afval_dataset)
    model_cls = {cls._meta.model_name: cls for cls in factory.build_models()}["containers"]
    instance = model_cls(pk=99)
    original_display_field = model_cls._display_field

    try:
        model_cls._display_field = None
        assert str(instance) == f"(no title: {model_cls._meta.object_name} #99)"
        assert model_cls.has_display_field() is False
        assert model_cls.get_display_field() is None
    finally:
        model_cls._display_field = original_display_field


@pytest.mark.django_db
def test_get_field_schema_returns_schema_for_forward_and_reverse_relations(afval_dataset):
    factory = DjangoModelFactory(afval_dataset)
    model_cls = {cls._meta.model_name: cls for cls in factory.build_models()}["containers"]
    cluster_field = model_cls._meta.get_field("cluster")

    schema_field = model_cls.get_field_schema(cluster_field)
    reverse_schema_field = model_cls.get_field_schema(cluster_field.remote_field)

    assert schema_field is cluster_field.field_schema
    assert reverse_schema_field is cluster_field.field_schema


@pytest.mark.django_db
def test_get_field_schema_rejects_non_dynamic_and_auto_created_fields(afval_dataset):
    factory = DjangoModelFactory(afval_dataset)
    model_cls = {cls._meta.model_name: cls for cls in factory.build_models()}["containers"]

    with pytest.raises(
        ValueError,
        match="only usable on fields from on DynamicModel instances",
    ):
        DynamicModel.get_field_schema(Dataset._meta.get_field("name"))

    auto_created_field = type(
        "FieldStub",
        (),
        {"model": model_cls, "auto_created": True, "name": "generated_relation"},
    )()
    with pytest.raises(
        ValueError,
        match=r"can't be used on 'containers.generated_relation'",
    ):
        DynamicModel.get_field_schema(auto_created_field)

    missing_schema_field = type(
        "FieldStub",
        (),
        {"model": model_cls, "auto_created": False, "name": "broken_field"},
    )()
    with pytest.raises(AttributeError):
        DynamicModel.get_field_schema(missing_schema_field)


def dictfetchall(cursor):
    """Return all rows from a cursor as a dict"""
    # Django's connection.cursor() doesn't offer a way to pass RealDictCursor.
    # This code is straight from the Django docs:
    columns = [col[0] for col in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


@pytest.mark.django_db
def test_dataset_has_geometry_fields(afval_dataset, hr_dataset):
    """Prove that has_geometry_fields property is true if
    and only if a geometry field exists
    """
    assert afval_dataset.has_geometry_fields
    assert not hr_dataset.has_geometry_fields


@pytest.mark.django_db
def test_dataset_with_singular_pk_has_correct_id_field(meetbouten_dataset):
    """Prove that Datasettable has correct id_field for table with single PK."""
    meetbouten_dst = DatasetTable.objects.get(name="meetbouten")
    assert meetbouten_dst.id_field == "identificatie"


@pytest.mark.django_db
def test_dataset_with_compound_pk_has_correct_id_field(gebieden_dataset):
    """Prove that Datasettable has correct id_field for table with compound PK."""
    gebieden_dst = DatasetTable.objects.get(name="bouwblokken")
    assert gebieden_dst.id_field == "id"


@pytest.mark.django_db
def test_datasetversion_status_choices(meetbouten_dataset):
    """Prove that the status field of DatasetVersion has the correct choices."""
    schema = meetbouten_dataset.schema
    assert schema.versions["v1"]["status"] == DatasetVersionSchema.Status.stable.value
    assert schema.versions["v2"]["status"] == DatasetVersionSchema.Status.deprecated.value
    assert meetbouten_dataset.versions.first().status == DatasetVersion.Status.STABLE
    assert meetbouten_dataset.versions.last().status == DatasetVersion.Status.DEPRECATED


@pytest.mark.django_db
def test_update_version_status_to_discontinued(fietspaaltjes_dataset):
    """Prove that the status field of DatasetVersion can be updated to 'discontinued'."""
    assert fietspaaltjes_dataset.versions.first().status == DatasetVersion.Status.STABLE

    # update version to discontinued
    version = fietspaaltjes_dataset.versions.first()
    version.status = DatasetVersion.Status.DISCONTINUED
    version.save(update_fields=["status"])
    version.refresh_from_db()

    assert fietspaaltjes_dataset.versions.first().status == DatasetVersion.Status.DISCONTINUED


@pytest.mark.django_db
def test_dataset_create_models_returns_empty_when_db_disabled(afval_dataset):
    afval_dataset.enable_db = False

    assert afval_dataset.create_models() == []


@pytest.mark.django_db
def test_dataset_create_models_uses_django_model_factory(monkeypatch, afval_dataset):
    factory_calls = []

    class FactoryStub:
        def __init__(self, dataset, base_app_name=None, base_model=None):
            factory_calls.append(
                {
                    "dataset": dataset,
                    "base_app_name": base_app_name,
                    "base_model": base_model,
                }
            )

        def build_models(self):
            return ["built-model"]

    monkeypatch.setattr(
        "schematools.contrib.django.factories.DjangoModelFactory",
        FactoryStub,
    )

    result = afval_dataset.create_models(base_app_name="tests.app", base_model=LooseRelationField)

    assert result == ["built-model"]
    assert factory_calls == [
        {
            "dataset": afval_dataset,
            "base_app_name": "tests.app",
            "base_model": LooseRelationField,
        }
    ]
