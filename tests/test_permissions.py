from __future__ import annotations

import json
import logging
from pathlib import Path
from unittest.mock import Mock

import pytest
from click.testing import CliRunner
from psycopg.errors import DuplicateObject
from sqlalchemy import Connection, text
from sqlalchemy.exc import ProgrammingError

from schematools.cli import permissions_apply
from schematools.db.layout import Deployment, plan_layout
from schematools.db.permissions import (
    apply_profile_permissions,
    apply_schema_and_profile_permissions,
    apply_schema_permissions,
    revoke_schema_permissions,
)
from schematools.domain.graph import JsonGraphRepository
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    Graph,
    Permission,
    PermissionLevel,
    Profile,
    ProfileDataset,
    ProfileTable,
    Scope,
    Table,
)
from schematools.factories import tables_factory


@pytest.fixture
def permission_graph(tmp_path: Path, here: Path):
    """Load authored fixtures directly through the canonical JSON repository."""
    for folder in ("datasets", "profiles", "publishers", "scopes/test", "scopes/HARRY"):
        (tmp_path / folder).mkdir(parents=True)
    for publisher_id in ("unknown", "GLEBZ", "HARRY"):
        (tmp_path / "publishers" / f"{publisher_id}.json").write_text(
            json.dumps({"id": publisher_id})
        )
    for scope_id in (
        "OPENBAAR",
        "LEVEL/A",
        "LEVEL/B",
        "LEVEL/C",
        "LEVEL/D",
        "LEVEL/E",
        "LEVEL/F",
        "LEVEL/A1",
        "LEVEL/A2",
        "LEVEL/B1",
        "LEVEL/B2",
        "LEVEL/C1",
        "LEVEL/C2",
        "BAG/R",
        "BRK/RSN",
        "BRK/RO",
        "BRK/ENCODED",
        "BRK/RID",
        "BRP/R",
        "BRP/RNAME",
        "HR/R",
        "FP/MD",
        "FP/MDW",
    ):
        filename = scope_id.lower().replace("/", "_")
        (tmp_path / "scopes" / "test" / f"{filename}.json").write_text(
            json.dumps({"id": scope_id})
        )
    for scope_file in (here / "files/scopes/HARRY").glob("*.json"):
        (tmp_path / "scopes/HARRY" / scope_file.name).write_text(scope_file.read_text())

    def load(*filenames: str) -> Graph:
        sources = {
            filename: json.loads((here / "files/datasets" / filename).read_text())
            for filename in dict.fromkeys(("gebieden.json", "verblijfsobjecten.json", *filenames))
        }
        for data in sources.values():
            folder = tmp_path / "datasets" / data["id"]
            folder.mkdir(exist_ok=True)
            (folder / "dataset.json").write_text(json.dumps(data))
        graph = JsonGraphRepository(tmp_path).materialize()
        return Graph(
            [graph.get_dataset(sources[filename]["id"]) for filename in filenames],
            publishers=graph.publishers.values(),
            scopes=graph.scopes.values(),
        )

    return load


@pytest.fixture
def create_graph_tables(engine, local_metadata):
    def create(graph: Graph) -> None:
        layout = plan_layout(graph)
        for dataset in graph:
            for version in dataset.versions:
                tables_factory(dataset, local_metadata, version=version.id, layout=layout)
        local_metadata.create_all(bind=engine)

    return create


def test_revoke_permissions_quotes_role_identifiers(engine, dbsession):
    with engine.connect() as connection:
        connection.execute(text('CREATE ROLE "scope_quote""test"'))
        connection.execute(text("CREATE TABLE public.quote_role_permissions (id serial)"))
        connection.execute(
            text('GRANT SELECT ON public.quote_role_permissions TO "scope_quote""test"')
        )
        connection.execute(
            text('GRANT SELECT ON SEQUENCE public.quote_role_permissions_id_seq TO "scope_quote""test"')
        )
        privileges = text(
            "SELECT has_table_privilege(:role, 'public.quote_role_permissions', 'SELECT'), "
            "has_sequence_privilege(:role, 'public.quote_role_permissions_id_seq', 'SELECT')"
        )
        parameters = {"role": 'scope_quote"test'}
        assert tuple(connection.execute(privileges, parameters).one()) == (True, True)

        revoke_schema_permissions(connection)

        assert tuple(connection.execute(privileges, parameters).one()) == (False, False)


def test_graph_and_profile_grants_use_supplied_deployment_origins(engine, dbsession, caplog):
    public = Scope("OPENBAAR")
    restricted = Scope("CITY/READ")
    dataset = Dataset("city", scopes=frozenset({public}))
    table = Table("points", dataset=dataset)
    key = Field("id", table=table)
    value = Field("longValue", table=table, shortname_override="v", scopes=frozenset({restricted}))
    table.fields = (key, value)
    table.identifier_fields = (key,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    profile_scope = Scope("PROFILE/VIEW")
    graph = Graph(
        [dataset],
        scopes=[public, restricted, profile_scope],
        profiles=[],
    )
    layout = plan_layout(
        graph,
        Deployment(
            database_schema="stage",
            table_names={("city", "v1", "points"): "city_points_v1_new"},
        ),
    )
    profile = Profile("view", scopes=frozenset({profile_scope}))
    profile_dataset = ProfileDataset(dataset, profile=profile)
    profile_table = ProfileTable(
        table,
        Permission(PermissionLevel.NONE),
        dataset=profile_dataset,
        field_permissions={value: Permission(PermissionLevel.READ)},
    )
    profile_dataset.tables = {table.id: profile_table}
    profile.datasets = {dataset.id: profile_dataset}
    graph = Graph([dataset], scopes=[public, restricted, profile_scope], profiles=[profile])
    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA IF NOT EXISTS stage"))
    with (
        caplog.at_level(logging.INFO, logger="schematools.db.permissions"),
        engine.begin() as connection,
    ):
        apply_schema_permissions(
            connection,
            graph.datasets,
            verbose=1,
            layout=layout,
        )
        apply_profile_permissions(
            connection,
            list(graph.profiles.values()),
            graph.datasets,
            verbose=1,
            layout=layout,
        )
    assert "GRANT SELECT (v) ON TABLE stage.city_points_v1_new TO scope_city_read" in caplog.text
    assert (
        "GRANT SELECT (v) ON TABLE stage.city_points_v1_new TO scope_profile_view" in caplog.text
    )
    assert "GRANT SELECT (id) ON TABLE stage.city_points_v1_new TO scope_openbaar" in caplog.text
    assert "ON TABLE public." not in caplog.text


@pytest.mark.parametrize("default_version", ["v1", "v2"])
def test_profile_grants_use_default_version_bindings(monkeypatch, default_version):
    dataset = Dataset("city", default_version_id=default_version)
    table = Table("points", dataset=dataset)
    key = Field("id", table=table)
    table.fields = (key,)
    table.identifier_fields = (key,)
    dataset.versions = tuple(
        DatasetVersion(version, (table,), dataset=dataset) for version in ("v1", "v2")
    )
    profile = Profile("view", scopes=frozenset({Scope("PROFILE/VIEW")}))
    profile_dataset = ProfileDataset(
        dataset,
        Permission(PermissionLevel.READ),
        profile=profile,
    )
    profile.datasets = {dataset.id: profile_dataset}
    graph = Graph([dataset], profiles=[profile])
    layout = plan_layout(
        graph,
        Deployment(
            table_names={
                ("city", version, "points"): f"city_points_{version}"
                for version in ("v1", "v2")
            },
        ),
    )
    statements = []
    monkeypatch.setattr(
        "schematools.db.permissions._execute_grants",
        lambda _conn, grants, **_kwargs: statements.extend(str(grant) for grant in grants),
    )

    apply_profile_permissions(
        Mock(spec=Connection),
        [profile],
        graph.datasets,
        layout=layout,
    )

    assert statements == [
        f"GRANT SELECT ON TABLE public.city_points_{default_version} TO scope_profile_view"
    ]


def test_permissions_cli_applies_graph_permissions_end_to_end(
    engine, dbsession, monkeypatch, tmp_path: Path
):
    repository_root = tmp_path
    dataset_file = repository_root / "datasets" / "cli_permissions" / "dataset.json"
    dataset_file.parent.mkdir(parents=True)
    (repository_root / "profiles").mkdir()
    publisher_file = repository_root / "publishers" / "unknown.json"
    publisher_file.parent.mkdir()
    publisher_file.write_text(json.dumps({"id": "unknown"}))
    public_scope_file = repository_root / "scopes" / "public" / "openbaar.json"
    public_scope_file.parent.mkdir(parents=True)
    public_scope_file.write_text(json.dumps({"id": "OPENBAAR"}))
    dataset_file.write_text(
        json.dumps(
            {
                "type": "dataset",
                "id": "cli_permissions",
                "title": "CLI permissions",
                "publisher": "unknown",
                "defaultVersion": "v1",
                "versions": {
                    "v1": {
                        "version": "1.0.0",
                        "status": "stable",
                        "tables": [
                            {
                                "id": "items",
                                "type": "table",
                                "version": "1.0.0",
                                "schema": {
                                    "type": "object",
                                    "required": ["id"],
                                    "properties": {"id": {"type": "string"}},
                                },
                            }
                        ],
                    }
                },
            }
        )
    )
    monkeypatch.setattr("schematools.cli._get_engine", lambda _db_url: engine)
    _create_role(engine, "scope_openbaar")
    with engine.begin() as connection:
        connection.execute(text("DROP TABLE IF EXISTS public.cli_permissions_items_v1"))
        connection.execute(
            text("CREATE TABLE public.cli_permissions_items_v1 (id text PRIMARY KEY)")
        )
        connection.execute(
            text("GRANT INSERT ON public.cli_permissions_items_v1 TO scope_openbaar")
        )

    result = CliRunner().invoke(
        permissions_apply,
        [
            "--db-url",
            "postgresql://example/db",
            str(repository_root),
        ],
    )

    assert result.exit_code == 0, result.output
    with engine.connect() as connection:
        privileges = connection.execute(
            text(
                "SELECT has_table_privilege("
                "'scope_openbaar', 'public.cli_permissions_items_v1', 'SELECT'), "
                "has_table_privilege("
                "'scope_openbaar', 'public.cli_permissions_items_v1', 'INSERT'), "
                "has_table_privilege("
                "'write_cli_permissions', 'public.cli_permissions_items_v1', 'INSERT')"
            )
        ).one()
    assert tuple(privileges) == (True, False, True)


class TestReadPermissions:
    @pytest.fixture(autouse=True)
    def _table_factory(self, create_graph_tables):
        self.create_tables = create_graph_tables

    def test_auto_permissions(self, engine, permission_graph, dbsession):
        """
        Prove that roles are automatically created for each scope in the schema
        LEVEL/A --> scope_level_a
        LEVEL/B --> scope_level_b
        LEVEL/C --> scope_level_c
        """
        graph = permission_graph("gebieden_auth.json")
        self.create_tables(graph)

        # Apply the permissions from Schema and Profiles.
        apply_schema_and_profile_permissions(engine, graph)
        _check_select_permission_granted(engine, "scope_level_a", "gebieden_buurten_v1")
        _check_select_permission_granted(
            engine, "scope_level_b", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_c", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )

    @pytest.mark.parametrize("with_datasets", [False, True])
    def test_roles_created(self, engine, permission_graph, dbsession, with_datasets):
        graph = permission_graph("gebieden_auth.json") if with_datasets else Graph([])
        if with_datasets:
            self.create_tables(graph)
        graph = Graph(
            graph.datasets.values(),
            scopes=[
                *graph.scopes.values(),
                Scope("certain_role"),
                Scope("another_role"),
            ],
            profiles=graph.profiles.values(),
        )
        apply_schema_and_profile_permissions(
            engine,
            graph,
        )
        _check_role_exists(engine, "scope_certain_role")
        _check_role_exists(engine, "scope_another_role")

    def test_all_profile_permissions(
        self,
        engine,
        permission_graph,
        caplog,
        dbsession,
    ):
        """Prove that the profiles are properly included in the grants."""
        graph = permission_graph(
            "verblijfsobjecten.json",
            "gebieden_auth_scopes.json",
            "brk.json",
            "brp.json",
            "parkeervakken.json",
        )
        brk_table = graph.get_dataset("brk").get_table_by_id("kadastraleobjecten")
        brp_table = graph.get_dataset("brp").get_table_by_id("ingeschrevenpersonen")
        gebieden_table = graph.get_dataset("gebieden").get_table_by_id("bouwblokken")
        profiles = []
        for profile_id, scope_id, table, permission, fields, filters in (
            (
                "brk_read",
                "BRK/ENCODED",
                brk_table,
                Permission(PermissionLevel.SUBOBJECTS_ONLY),
                {
                    brk_table.get_field_by_id(name): Permission(PermissionLevel.ENCODED)
                    for name in ("volgnummer", "identificatie")
                },
                (),
            ),
            (
                "brk_read_id",
                "BRK/RID",
                brk_table,
                Permission(PermissionLevel.SUBOBJECTS_ONLY),
                {
                    brk_table.get_field_by_id(name): Permission(PermissionLevel.READ)
                    for name in ("id", "volgnummer")
                },
                (),
            ),
            (
                "brp_medewerker",
                "BRP/RNAME",
                brp_table,
                Permission(PermissionLevel.READ),
                {},
                (("bsn", "lastname"), ("postcode", "lastname")),
            ),
            (
                "medewerker",
                "FP/MD",
                gebieden_table,
                Permission(PermissionLevel.SUBOBJECTS_ONLY),
                {
                    gebieden_table.get_field_by_id("ligtInBuurt"): Permission(
                        PermissionLevel.ENCODED
                    ),
                    gebieden_table.get_field_by_id("beginGeldigheid"): Permission(
                        PermissionLevel.RANDOM, "-15"
                    ),
                },
                (),
            ),
        ):
            profile = Profile(profile_id, scopes=frozenset({graph.scopes[scope_id]}))
            dataset = ProfileDataset(table.dataset, profile=profile)
            dataset.tables = {
                table.id: ProfileTable(
                    table,
                    permission,
                    field_permissions=fields,
                    mandatory_filtersets=filters,
                    dataset=dataset,
                )
            }
            profile.datasets = {dataset.id: dataset}
            if profile_id == "medewerker":
                parking = graph.get_dataset("parkeervakken")
                profile.datasets = {
                    **profile.datasets,
                    parking.id: ProfileDataset(
                        parking, Permission(PermissionLevel.READ), profile=profile
                    ),
                }
            profiles.append(profile)
        graph = Graph(
            graph.datasets.values(),
            scopes=graph.scopes.values(),
            profiles=profiles,
        )
        self.create_tables(graph)

        # Apply the permissions from profiles alone.
        with (
            caplog.at_level(logging.INFO, logger="schematools.db.permissions"),
            engine.connect() as conn,
        ):
            apply_profile_permissions(
                conn,
                list(graph.profiles.values()),
                graph.datasets,
                verbose=1,
                layout=plan_layout(graph),
            )

        grants = [
            grant for grant in _filter_grant_statements(caplog) if grant.startswith("GRANT ")
        ]
        assert grants == [
            "GRANT SELECT ON SEQUENCE public.parkeervakken_parkeervakken_regimes_v1_id_seq TO scope_fp_md",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_encoded",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rid",
            'GRANT SELECT ON TABLE public.brp_ingeschrevenpersonen_v1 TO "scope_brp_rname.filtered"',
            "GRANT SELECT ON TABLE public.gebieden_bouwblokken_v1 TO scope_fp_md",
            "GRANT SELECT ON TABLE public.parkeervakken_parkeervakken_regimes_v1 TO scope_fp_md",
            "GRANT SELECT ON TABLE public.parkeervakken_parkeervakken_v1 TO scope_fp_md",
        ]

    def test_auto_permissions_with_scopes(self, engine, permission_graph, dbsession):
        """
        Prove that roles are automatically created for each Scope objects.

        Scope objects are properly resolved and permissions granted.
        Using Scope objects in the scopes/HARRY folder on dataset, table, and field level.
        Ensure we can still use auth strings in the same schema.
        """
        graph = permission_graph("gebieden_auth_scopes.json")
        self.create_tables(graph)

        # Apply the permissions from Schema and Profiles.
        apply_schema_and_profile_permissions(engine, graph)
        _check_select_permission_granted(engine, "scope_harry_one", "gebieden_buurten_v1")
        _check_select_permission_granted(
            engine, "scope_harry_two", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_harry_three", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )

        # Check if auth strings in the same schema also work.
        _check_select_permission_granted(
            engine,
            "scope_level_d",
            "gebieden_bouwblokken_v1",
            "ligt_in_buurt_id, ligt_in_buurt_loose_id",
        )

    def test_nm_relations_permissions(self, engine, permission_graph, dbsession, caplog):
        graph = permission_graph("kadastraleobjecten.json")
        self.create_tables(graph)

        _create_role(engine, "scope_openbaar")
        _create_role(engine, "scope_brk_rsn")
        _create_role(engine, "scope_brk_ro")

        # Check if the roles exist, the tables exist,
        # and the roles have no read privilege on the tables.
        _check_select_permission_denied(engine, "scope_openbaar", "brk_kadastraleobjecten_v1")
        _check_select_permission_denied(engine, "scope_brk_rsn", "brk_kadastraleobjecten_v1")
        _check_select_permission_denied(engine, "scope_brk_ro", "brk_kadastraleobjecten_v1")

        # make sure role 'write_brk' exists
        # The role exists now for all test following this statement
        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine,
                graph,
                verbose=1,
            )

        grants = [
            grant for grant in _filter_grant_statements(caplog) if grant.startswith("GRANT ")
        ]
        assert grants == [
            "GRANT SELECT (begin_geldigheid) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (eind_geldigheid) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (id) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (identificatie) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (koopsom) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_ro",
            "GRANT SELECT (neuron_id) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (registratiedatum) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (soort_cultuur_onbebouwd_code) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_ro",
            "GRANT SELECT (soort_cultuur_onbebouwd_omschrijving) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_ro",
            "GRANT SELECT (soort_grootte) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT (volgnummer) ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject__id_seq TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject_v1 TO scope_brk_rsn",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastraleobjecten_v1 TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject__id_seq TO write_brk",
        ]

        # table denied
        _check_select_permission_denied(engine, "scope_openbaar", "brk_kadastraleobjecten_v1")
        _check_select_permission_denied(engine, "scope_openbaar", "brk_kadastraleobjecten_v1", "koopsom")

        # table denied, column granted, auth level dataset
        _check_select_permission_denied(engine, "scope_brk_rsn", "brk_kadastraleobjecten_v1")
        _check_select_permission_denied(engine, "scope_brk_rsn", "brk_kadastraleobjecten_v1", "koopsom")
        _check_select_permission_granted(
            engine, "scope_brk_rsn", "brk_kadastraleobjecten_v1", "identificatie"
        )

        # table denied, column granted, auth level field
        _check_select_permission_denied(engine, "scope_brk_ro", "brk_kadastraleobjecten_v1")
        _check_select_permission_granted(engine, "scope_brk_ro", "brk_kadastraleobjecten_v1", "koopsom")

        # nm relations table tests, should have dataset auth level: brk_rsn
        _check_select_permission_denied(
            engine, "scope_openbaar", "brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject_v1"
        )
        _check_select_permission_denied(
            engine, "scope_brk_ro", "brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject_v1"
        )
        _check_select_permission_granted(
            engine, "scope_brk_rsn", "brk_kadastraleobjecten_is_ontstaan_uit_kadastraalobject_v1"
        )

    def test_brk_permissions(self, engine, permission_graph, dbsession, caplog):
        """Prove that a dataset with many nested tables get the proper permissions."""
        graph = permission_graph("brk_without_bag_relations.json")
        self.create_tables(graph)

        # make sure role 'write_brk' exists
        # The role exists now for all test following this statement
        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine,
                graph,
                verbose=1,
            )

        grants = [
            grant for grant in _filter_grant_statements(caplog) if grant.startswith("GRANT ")
        ]
        assert grants == [
            "GRANT SELECT ON SEQUENCE public.brk_aantekeningenkadastraleobjecten_heeft_betrokken_pers_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_aantekeningenrechten_heeft_betrokken_persoon_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_aantekeningenrechten_is_gbsd_op_sdl_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_kadastraleobjecten_hft_rel_mt_vot_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_kadastraleobjecten_soort_cultuur_bebouwd_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_stukdelen_is_bron_voor_aantekening_kadastraal_object_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_stukdelen_is_bron_voor_aantekening_recht_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON SEQUENCE public.brk_stukdelen_is_bron_voor_zakelijk_recht_v1_id_seq TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aantekeningenkadastraleobjecten_heeft_betrokken_persoon_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aantekeningenkadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aantekeningenrechten_heeft_betrokken_persoon_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aantekeningenrechten_is_gbsd_op_sdl_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aantekeningenrechten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_aardzakelijkerechten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_gemeentes_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastralegemeentecodes_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastralegemeentes_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_hft_rel_mt_vot_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_soort_cultuur_bebouwd_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastraleobjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastralesecties_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_kadastralesubjecten_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_meta_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_stukdelen_is_bron_voor_aantekening_kadastraal_object_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_stukdelen_is_bron_voor_aantekening_recht_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_stukdelen_is_bron_voor_zakelijk_recht_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_stukdelen_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_tenaamstellingen_v1 TO scope_brk_rsn",
            "GRANT SELECT ON TABLE public.brk_zakelijkerechten_v1 TO scope_brk_rsn",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aantekeningenkadastraleobjecten_heeft_betrokken_persoon_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aantekeningenkadastraleobjecten_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aantekeningenrechten_heeft_betrokken_persoon_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aantekeningenrechten_is_gbsd_op_sdl_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aantekeningenrechten_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_aardzakelijkerechten_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_gemeentes_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastralegemeentecodes_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastralegemeentes_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastraleobjecten_hft_rel_mt_vot_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastraleobjecten_soort_cultuur_bebouwd_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastraleobjecten_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastralesecties_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_kadastralesubjecten_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_meta_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_stukdelen_is_bron_voor_aantekening_kadastraal_object_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_stukdelen_is_bron_voor_aantekening_recht_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_stukdelen_is_bron_voor_zakelijk_recht_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_stukdelen_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_tenaamstellingen_v1 TO write_brk",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.brk_zakelijkerechten_v1 TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_aantekeningenkadastraleobjecten_heeft_betrokken_pers_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_aantekeningenrechten_heeft_betrokken_persoon_v1_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_aantekeningenrechten_is_gbsd_op_sdl_v1_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_kadastraleobjecten_hft_rel_mt_vot_v1_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_kadastraleobjecten_soort_cultuur_bebouwd_v1_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_stukdelen_is_bron_voor_aantekening_kadastraal_object_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_stukdelen_is_bron_voor_aantekening_recht_v1_id_seq TO write_brk",
            "GRANT USAGE ON SEQUENCE public.brk_stukdelen_is_bron_voor_zakelijk_recht_v1_id_seq TO write_brk",
        ]

    def test_openbaar_permissions(self, engine, permission_graph, dbsession, caplog):
        """
        Prove that the default auth scope is "OPENBAAR".
        """

        graph = permission_graph("afval.json")
        self.create_tables(graph)

        # Create postgres roles
        _create_role(engine, "scope_openbaar")
        _create_role(engine, "scope_bag_r")
        # Check if the roles exist, the tables exist,
        # and the roles have no read privilige on the tables.
        _check_select_permission_denied(engine, "scope_openbaar", "afvalwegingen_containers_v1")
        _check_select_permission_denied(engine, "scope_bag_r", "afvalwegingen_clusters_v1")

        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine=engine,
                graph=graph,
                verbose=1,
            )

        grants = [
            grant for grant in _filter_grant_statements(caplog) if grant.startswith("GRANT ")
        ]
        assert grants == [
            "GRANT SELECT ON TABLE public.afvalwegingen_clusters_v1 TO scope_bag_r",
            "GRANT SELECT ON TABLE public.afvalwegingen_containers_v1 TO scope_openbaar",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.afvalwegingen_clusters_v1 TO write_afvalwegingen",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.afvalwegingen_containers_v1 TO write_afvalwegingen",
        ]

        _check_select_permission_granted(engine, "scope_openbaar", "afvalwegingen_containers_v1")
        _check_select_permission_denied(engine, "scope_openbaar", "afvalwegingen_clusters_v1")

        for bag_r_role in ("scope_bag_r", "scope_bag_r.filtered"):
            _check_select_permission_denied(engine, bag_r_role, "afvalwegingen_containers_v1")
            _check_select_permission_granted(engine, bag_r_role, "afvalwegingen_clusters_v1")

    def test_interacting_permissions(self, engine, permission_graph, dbsession):
        """
        Prove that dataset, table, and field permissions are set
        according to the "OF-OF" Exclusief principle:

        * Een user met scope LEVEL/A mag alles uit de dataset gebieden zien,
          behalve tabel bouwblokken.
        * Een user met scope LEVEL/B mag alle velden van tabel bouwblokken zien,
          behalve beginGeldigheid.
        * Een user met scope LEVEL/C mag veld beginGeldigheid zien.
        """

        graph = permission_graph("gebieden_auth.json")
        self.create_tables(graph)

        # Create postgres roles
        test_roles = ["scope_level_a", "scope_level_b", "scope_level_c"]
        for test_role in test_roles:
            _create_role(engine, test_role)

        # Check if the roles exist, the tables exist,
        # and the roles have no read privilige on the tables.
        for test_role in test_roles:
            for table in ["gebieden_bouwblokken_v1", "gebieden_buurten_v1"]:
                _check_select_permission_denied(engine, test_role, table)

        # Apply the permissions from Schema and Profiles.
        apply_schema_and_profile_permissions(engine, graph)

        # Check if the read priviliges are correct
        _check_select_permission_denied(engine, "scope_level_a", "gebieden_bouwblokken_v1")
        _check_select_permission_granted(engine, "scope_level_a", "gebieden_buurten_v1")

        _check_select_permission_granted(
            engine, "scope_level_b", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_denied(
            engine, "scope_level_b", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_b", "gebieden_buurten_v1")

        _check_select_permission_denied(
            engine, "scope_level_c", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_c", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_c", "gebieden_buurten_v1")

    def test_check_all_versions_get_permissions(self, engine, permission_graph, dbsession) -> None:
        """Ensure that permissions are applied to both stable and experimental versions
        of a dataset."""
        graph = permission_graph("auth_on_multiple_versions.json")
        self.create_tables(graph)

        _create_role(engine, "scope_fp_mdw")
        _create_role(engine, "write_dataset")

        for table in ["dataset_productiontable_v1", "dataset_experimentaltable_v1"]:
            _check_select_permission_denied(engine, "scope_fp_mdw", table)

        apply_schema_and_profile_permissions(engine, graph)

        for table in ["dataset_productiontable_v1", "dataset_experimentaltable_v1"]:
            _check_select_permission_granted(engine, "scope_fp_mdw", table)
            _check_insert_permission_granted(engine, "write_dataset", table, "id", "'a3be'")

    def test_auth_list_permissions(self, engine, permission_graph, dbsession):
        """
        Prove that dataset, table, and field permissions are set,
        according to the "OF-OF" Exclusief principle.
        Prove that when the auth property is a list of scopes, this is interpreted as "OF-OF".

        * Een user met scope LEVEL/A1 of LEVEL/A2 mag alles uit de dataset gebieden zien,
          behalve tabel bouwblokken.
        * Een user met scope LEVEL/B1 of LEVEL/B2 mag alle velden van tabel bouwblokken zien,
          behalve beginGeldigheid.
        * Een user met scope LEVEL/C1 of LEVEL/B2 mag veld beginGeldigheid zien.
        """
        graph = permission_graph("gebieden_auth_list.json")
        self.create_tables(graph)

        # Create postgres roles
        test_roles = [
            "scope_level_a1",
            "scope_level_a2",
            "scope_level_b1",
            "scope_level_b2",
            "scope_level_c1",
            "scope_level_c2",
        ]
        for test_role in test_roles:
            _create_role(engine, test_role)

        # Check if the roles exist, the tables exist,
        # and the roles have no read privilige on the tables.
        for test_role in test_roles:
            for table in ["gebieden_bouwblokken_v1", "gebieden_buurten_v1"]:
                _check_select_permission_denied(engine, test_role, table)

        # Apply the permissions from Schema and Profiles.
        apply_schema_and_profile_permissions(engine, graph)

        # Check if the read priviliges are correct
        _check_select_permission_denied(engine, "scope_level_a1", "gebieden_bouwblokken_v1")
        _check_select_permission_granted(engine, "scope_level_a1", "gebieden_buurten_v1")
        _check_select_permission_denied(engine, "scope_level_a2", "gebieden_bouwblokken_v1")
        _check_select_permission_granted(engine, "scope_level_a2", "gebieden_buurten_v1")

        _check_select_permission_granted(
            engine, "scope_level_b1", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_denied(
            engine, "scope_level_b1", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_b1", "gebieden_buurten_v1")
        _check_select_permission_granted(
            engine, "scope_level_b2", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_denied(
            engine, "scope_level_b2", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_b2", "gebieden_buurten_v1")

        _check_select_permission_denied(
            engine, "scope_level_c1", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_c1", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_c1", "gebieden_buurten_v1")

        _check_select_permission_denied(
            engine, "scope_level_c2", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_c2", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_c2", "gebieden_buurten_v1")

        # Check that there are no INSERT, UPDATE, TRUNCATE, DELETE privileges
        _check_insert_permission_denied(
            engine, "scope_level_b1", "gebieden_bouwblokken_v1", "id", "'abc'"
        )
        _check_update_permission_denied(
            engine, "scope_level_b1", "gebieden_bouwblokken_v1", "id", "'def'", "id = 'abc'"
        )
        _check_delete_permission_denied(
            engine, "scope_level_b1", "gebieden_bouwblokken_v1", "id = 'abc'"
        )
        _check_truncate_permission_denied(engine, "scope_level_b1", "gebieden_bouwblokken_v1")

    def test_auto_create_roles(self, engine, permission_graph, dbsession, caplog):
        """
        Prove that dataset, table, and field permissions are set according,
        to the "OF-OF" Exclusief principle:

        * Een user met scope LEVEL/A mag alles uit de dataset gebieden zien,
          behalve tabel bouwblokken.
        * Een user met scope LEVEL/B mag alle velden van tabel bouwblokken zien,
          behalve beginGeldigheid.
        * Een user met scope LEVEL/C mag veld beginGeldigheid zien.

        Drie corresponderende users worden automatisch aangemaakt:
        'scope_level_a', 'scope_level_b', en 'scope_level_c;
        """

        graph = permission_graph("gebieden_auth.json")
        self.create_tables(graph)

        # These tests commented out due to: Error when trying to teardown test databases
        # Roles may still exist from previous test run. Uncomment when fixed:
        # _check_role_does_not_exist(engine, "scope_level_a")
        # _check_role_does_not_exist(engine, "scope_level_b")
        # _check_role_does_not_exist(engine, "scope_level_c")

        # Apply the permissions from Schema and Profiles.
        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine,
                graph,
                verbose=1,
            )

        grants = _filter_grant_statements(caplog)
        assert grants == [
            "GRANT SELECT (begin_geldigheid) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_c",
            "GRANT SELECT (begingeldigheid) ON TABLE public.gebieden_ggwgebieden_v1 TO scope_level_a",
            "GRANT SELECT (eind_geldigheid) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_b",
            "GRANT SELECT (eindgeldigheid) ON TABLE public.gebieden_ggwgebieden_v1 TO scope_level_a",
            "GRANT SELECT (id) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_b",
            "GRANT SELECT (id) ON TABLE public.gebieden_ggwgebieden_v1 TO scope_level_a",
            "GRANT SELECT (identificatie) ON TABLE public.gebieden_ggwgebieden_v1 TO scope_level_a",
            "GRANT SELECT (ligt_in_buurt_id) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_d",
            "GRANT SELECT (ligt_in_buurt_identificatie) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_d",
            "GRANT SELECT (ligt_in_buurt_loose_id) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_d",
            "GRANT SELECT (ligt_in_buurt_volgnummer) ON TABLE public.gebieden_bouwblokken_v1 TO scope_level_d",
            "GRANT SELECT (volgnummer) ON TABLE public.gebieden_ggwgebieden_v1 TO scope_level_a",
            "GRANT SELECT ON SEQUENCE public.gebieden_bouwblokken_ligt_in_buurt_v1_id_seq TO scope_level_d",
            "GRANT SELECT ON SEQUENCE public.gebieden_buurten_ligt_in_wijk_v1_id_seq TO scope_level_a",
            "GRANT SELECT ON SEQUENCE public.gebieden_ggwgebieden_bestaat_uit_buurten_v1_id_seq TO scope_level_e",
            "GRANT SELECT ON SEQUENCE public.gebieden_ggwgebieden_gebieds_grenzen_v1_id_seq TO scope_level_f",
            "GRANT SELECT ON TABLE public.gebieden_bouwblokken_ligt_in_buurt_v1 TO scope_level_d",
            "GRANT SELECT ON TABLE public.gebieden_buurten_ligt_in_wijk_v1 TO scope_level_a",
            "GRANT SELECT ON TABLE public.gebieden_buurten_v1 TO scope_level_a",
            "GRANT SELECT ON TABLE public.gebieden_ggwgebieden_bestaat_uit_buurten_v1 TO scope_level_e",
            "GRANT SELECT ON TABLE public.gebieden_ggwgebieden_gebieds_grenzen_v1 TO scope_level_f",
            "GRANT SELECT ON TABLE public.gebieden_wijken_v1 TO scope_level_a",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_bouwblokken_ligt_in_buurt_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_bouwblokken_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_buurten_ligt_in_wijk_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_buurten_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_ggwgebieden_bestaat_uit_buurten_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_ggwgebieden_gebieds_grenzen_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_ggwgebieden_v1 TO write_gebieden",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.gebieden_wijken_v1 TO write_gebieden",
            "GRANT USAGE ON SEQUENCE public.gebieden_bouwblokken_ligt_in_buurt_v1_id_seq TO write_gebieden",
            "GRANT USAGE ON SEQUENCE public.gebieden_buurten_ligt_in_wijk_v1_id_seq TO write_gebieden",
            "GRANT USAGE ON SEQUENCE public.gebieden_ggwgebieden_bestaat_uit_buurten_v1_id_seq TO write_gebieden",
            "GRANT USAGE ON SEQUENCE public.gebieden_ggwgebieden_gebieds_grenzen_v1_id_seq TO write_gebieden",
        ]

        # Check if roles exist and the read priviliges are correct
        _check_select_permission_denied(engine, "scope_level_a", "gebieden_bouwblokken_v1")
        _check_select_permission_granted(engine, "scope_level_a", "gebieden_buurten_v1")

        _check_select_permission_granted(
            engine, "scope_level_b", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_denied(
            engine, "scope_level_b", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_denied(engine, "scope_level_b", "gebieden_buurten_v1")

        _check_select_permission_denied(
            engine, "scope_level_c", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_c", "gebieden_bouwblokken_v1", "begin_geldigheid"
        )
        _check_select_permission_granted(
            engine, "scope_level_d", "gebieden_bouwblokken_v1", "ligt_in_buurt_loose_id"
        )
        _check_select_permission_granted(
            engine, "scope_level_d", "gebieden_bouwblokken_v1", "ligt_in_buurt_id"
        )
        _check_select_permission_granted(
            engine, "scope_level_d", "gebieden_bouwblokken_v1", "ligt_in_buurt_identificatie"
        )
        _check_select_permission_granted(
            engine, "scope_level_d", "gebieden_bouwblokken_v1", "ligt_in_buurt_volgnummer"
        )
        _check_select_permission_denied(engine, "scope_level_c", "gebieden_buurten_v1")
        _check_select_permission_denied(engine, "scope_level_d", "gebieden_buurten_v1")

        # Check the through table, for all columns
        _check_select_permission_granted(
            engine, "scope_level_e", "gebieden_ggwgebieden_bestaat_uit_buurten_v1"
        )
        # Check the nested table, for all columns
        _check_select_permission_granted(
            engine, "scope_level_f", "gebieden_ggwgebieden_gebieds_grenzen_v1"
        )
        # Check the through table
        _check_select_permission_denied(
            engine, "scope_level_a", "gebieden_ggwgebieden_bestaat_uit_buurten_v1"
        )
        # Check the nested table
        _check_select_permission_denied(
            engine, "scope_level_a", "gebieden_ggwgebieden_gebieds_grenzen_v1"
        )

    @pytest.mark.parametrize("empty_graph", [False, True])
    def test_graph_removes_permissions_for_absent_datasets(
        self, engine, permission_graph, dbsession, empty_graph
    ):
        """Only datasets in the authoritative graph retain permissions."""
        graph = permission_graph("gebieden_auth.json", "meetbouten.json")
        self.create_tables(graph)

        apply_schema_and_profile_permissions(engine, graph)
        _check_select_permission_granted(engine, "scope_level_a", "gebieden_buurten_v1")
        _check_select_permission_granted(engine, "scope_openbaar", "meetbouten_meetbouten_v1")

        apply_schema_and_profile_permissions(
            engine,
            Graph([])
            if empty_graph
            else Graph([graph.get_dataset("gebieden")], scopes=graph.scopes.values()),
        )
        _check_select_permission_denied(engine, "scope_openbaar", "meetbouten_meetbouten_v1")
        with engine.connect() as connection:
            has_sequence_access = connection.execute(
                text(
                    "SELECT has_sequence_privilege("
                    "'scope_openbaar', "
                    "'public.meetbouten_meetbouten_ligt_in_buurt_v1_id_seq', 'SELECT')"
                )
            ).scalar_one()
        assert not has_sequence_access
        if empty_graph:
            _check_select_permission_denied(engine, "scope_level_a", "gebieden_buurten_v1")
        else:
            _check_select_permission_granted(engine, "scope_level_a", "gebieden_buurten_v1")
            _check_select_permission_granted(
                engine, "scope_level_b", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
            )
            _check_select_permission_granted(
                engine, "scope_level_c", "gebieden_bouwblokken_v1", "begin_geldigheid"
            )

    def test_permissions_support_shortnames(self, engine, permission_graph, dbsession, caplog):
        """
        Prove that table, and field permissions are set on the shortnamed field.
        """

        graph = permission_graph("hr_auth.json")
        self.create_tables(graph)

        # Apply the permissions from Schema and Profiles.
        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine,
                graph,
                verbose=1,
            )

        grants = [
            grant for grant in _filter_grant_statements(caplog) if grant.startswith("GRANT ")
        ]
        assert grants == [
            "GRANT SELECT (identifier) ON TABLE public.hr_sbi_ac_v1 TO scope_level_b",
            "GRANT SELECT (sbi_ac_naam) ON TABLE public.hr_sbi_ac_v1 TO scope_level_b",
            "GRANT SELECT (sbi_ac_no) ON TABLE public.hr_sbi_ac_v1 TO scope_level_c",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.hr_sbi_ac_v1 TO write_hr",
        ]

        # Check if the read priviliges are correct
        for level_b_role in ("scope_level_b", "scope_level_b.filtered"):
            _check_select_permission_granted(engine, level_b_role, "hr_sbi_ac_v1", "sbi_ac_naam")
            _check_select_permission_denied(engine, level_b_role, "hr_sbi_ac_v1", "sbi_ac_no")

        for level_c_role in ("scope_level_c", "scope_level_c.filtered"):
            _check_select_permission_denied(engine, level_c_role, "hr_sbi_ac_v1", "sbi_ac_naam")
            _check_select_permission_granted(engine, level_c_role, "hr_sbi_ac_v1", "sbi_ac_no")


class TestWritePermissions:
    @pytest.fixture(autouse=True)
    def _table_factory(self, create_graph_tables):
        self.create_tables = create_graph_tables

    def test_dataset_write_role(self, engine, permission_graph, dbsession):
        """
        Prove that a write role with name write_{dataset.id} is created with DML rights
        Check INSERT, UPDATE, DELETE, TRUNCATE permissions
        Check that for SELECT permissions you need an additional scope role.
        """
        graph = permission_graph("gebieden_auth.json")
        self.create_tables(graph)

        # The write_ roles do not have SELECT permissions
        _check_insert_permission_denied(
            engine, "write_gebieden", "gebieden_bouwblokken_v1", "id", "'abc'"
        )

        apply_schema_and_profile_permissions(engine, graph)

        # Drop testuser in case previous tests did not terminate correctly
        with engine.begin() as connection:
            connection.execute(text("DROP ROLE IF EXISTS testuser"))

        _create_role(engine, "testuser")

        with engine.begin() as connection:
            connection.execute(text("GRANT write_gebieden TO testuser"))

        #  It is now possible to INSERT data into the dataset tables
        _check_insert_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id", "'abc'"
        )

        #  The write_ roles do have SELECT permissions, therefore testuser should not have it
        _check_select_permission_granted(engine, "testuser", "gebieden_bouwblokken_v1")

        #  With SELECT it is possible to UPDATE or DELETE on given condition
        _check_update_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id", "'def'", "id = 'abc'"
        )
        _check_delete_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id = 'abc'"
        )

        # Add SELECT permissions by granting the appropriate scope to the user
        with engine.begin() as connection:
            connection.execute(text("GRANT scope_level_b TO testuser"))

        # But now it's possible to SELECT the columns within scope level_b
        _check_select_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id, eind_geldigheid"
        )

        # And it's also possible to UPDATE and DELETE,
        # if the column for the condition is within scope
        _check_update_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id", "'def'", "id = 'abc'"
        )
        _check_delete_permission_granted(
            engine, "testuser", "gebieden_bouwblokken_v1", "id = 'def'"
        )

        # TRUNCATE is also allowed, even though the table is already empty by now
        _check_truncate_permission_granted(engine, "testuser", "gebieden_bouwblokken_v1")

    def test_multiple_datasets_write_roles(self, engine, permission_graph, dbsession):
        """
        Prove that the write_{dataset.id} roles only have DML rights for their associated
        dataset tables.
        """

        graph = permission_graph("afval.json", "parkeervakken.json")
        self.create_tables(graph)
        apply_schema_and_profile_permissions(engine, graph)

        # Drop testuser in case previous tests did not terminate correctly
        with engine.begin() as connection:
            connection.execute(text("DROP ROLE IF EXISTS parkeer_tester"))
            connection.execute(text("DROP ROLE IF EXISTS afval_tester"))

        _create_role(engine, "parkeer_tester")
        _create_role(engine, "afval_tester")

        with engine.begin() as connection:
            connection.execute(text("GRANT write_parkeervakken TO parkeer_tester"))
            connection.execute(text("GRANT write_afvalwegingen TO afval_tester"))

        #  parkeer_tester has INSERT permission on parkeervakken datasets
        _check_insert_permission_granted(
            engine, "parkeer_tester", "parkeervakken_parkeervakken_v1", "id", "'abc'"
        )
        #  afval_tester has INSERT permission on afvalwegingen datasets
        _check_insert_permission_granted(
            engine, "afval_tester", "afvalwegingen_containers_v1", "id", "3"
        )
        #  parkeer_tester has NO INSERT permission on afvalwegingen datasets
        _check_insert_permission_denied(
            engine, "parkeer_tester", "afvalwegingen_containers_v1", "id", "3"
        )
        #  afval_tester has NO INSERT permission on parkeervakken datasets
        _check_insert_permission_denied(
            engine, "afval_tester", "parkeervakken_parkeervakken_v1", "id", "'abc'"
        )

    def test_permissions_support_shortnames(self, engine, permission_graph, dbsession):
        """
        Prove that table, and field permissions are set on the shortnamed field.
        """
        graph = permission_graph("hr_auth.json")
        self.create_tables(graph)

        # Apply the permissions from Schema and Profiles.
        apply_schema_and_profile_permissions(engine, graph)

        # Check if the write priviliges are correct
        _check_insert_permission_granted(
            engine,
            "write_hr",
            "hr_sbi_ac_v1",
            "sbi_ac_naam,sbi_ac_no,identifier",
            "'berry','14641','15101051'",
        )

    def test_setting_additional_grants(self, engine, permission_graph, dbsession, caplog):
        """
        Prove that additional grants can be set using the extra argument.
        """

        graph = permission_graph("meetbouten.json")
        self.create_tables(graph)

        # Create the datasets_dataset table
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE datasets_dataset (id integer)"))

        # Apply the permissions to meetbouten and add the extra grants to datasets_dataset
        with caplog.at_level(logging.INFO, logger="schematools.db.permissions"):
            apply_schema_and_profile_permissions(
                engine,
                graph,
                verbose=1,
                additional_grants=("datasets_dataset:SELECT;scope_openbaar",),
            )

        grants = _filter_grant_statements(caplog)
        assert grants == [
            "GRANT SELECT ON SEQUENCE public.meetbouten_meetbouten_ligt_in_buurt_v1_id_seq TO scope_openbaar",
            "GRANT SELECT ON SEQUENCE public.meetbouten_metingen_refereertaanreferentiepunten_v1_id_seq TO scope_openbaar",
            "GRANT SELECT ON TABLE public.datasets_dataset TO scope_openbaar",
            "GRANT SELECT ON TABLE public.meetbouten_meetbouten_ligt_in_buurt_v1 TO scope_openbaar",
            "GRANT SELECT ON TABLE public.meetbouten_meetbouten_v1 TO scope_openbaar",
            "GRANT SELECT ON TABLE public.meetbouten_metingen_refereertaanreferentiepunten_v1 TO scope_openbaar",
            "GRANT SELECT ON TABLE public.meetbouten_metingen_v1 TO scope_openbaar",
            "GRANT SELECT ON TABLE public.meetbouten_referentiepunten_v1 TO scope_openbaar",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.meetbouten_meetbouten_ligt_in_buurt_v1 TO write_meetbouten",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.meetbouten_meetbouten_v1 TO write_meetbouten",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.meetbouten_metingen_refereertaanreferentiepunten_v1 TO write_meetbouten",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.meetbouten_metingen_v1 TO write_meetbouten",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON TABLE public.meetbouten_referentiepunten_v1 TO write_meetbouten",
            "GRANT USAGE ON SEQUENCE public.meetbouten_meetbouten_ligt_in_buurt_v1_id_seq TO write_meetbouten",
            "GRANT USAGE ON SEQUENCE public.meetbouten_metingen_refereertaanreferentiepunten_v1_id_seq TO write_meetbouten",
        ]

        # Check perms on the datasets_dataset table
        _check_select_permission_granted(engine, "scope_openbaar", "datasets_dataset")


def _create_role(engine, role):
    """Create role. If role already exists just fail and ignore.
    This may happen if a previous pytest did not terminate correctly.
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(f'CREATE ROLE "{role}"'))
    except ProgrammingError as e:
        if not isinstance(e.orig, DuplicateObject):
            raise


def _check_role_exists(engine, role):
    """Check if role does not exist"""
    with engine.begin() as connection:
        result = connection.execute(text(f"SELECT rolname FROM pg_roles WHERE rolname='{role}'"))
        rows = list(result)
        assert len(rows) == 1


def _check_role_does_not_exist(engine, role):
    """Check if role does not exist"""
    with engine.begin() as connection:
        result = connection.execute(text("SELECT rolname FROM pg_roles WHERE rolname=%s"), role)
        rows = list(result)
        assert len(rows) == 0


def _check_select_permission_denied(engine, role, table, column="*"):
    """Check if role has no SELECT permission on table.
    Fail if role, table or column does not exist.
    """
    with (
        pytest.raises(Exception, match=f"permission denied for table {table}"),
        engine.begin() as connection,
    ):
        connection.execute(text(f'SET ROLE "{role}"'))
        connection.execute(text(f"SELECT {column} FROM {table}"))
        connection.execute(text("RESET ROLE"))


def _check_select_permission_granted(engine, role, table, column="*"):
    """Check if role has SELECT permission on table.
    Fail if role, table or column does not exist.
    """
    with engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        result = connection.execute(text(f"SELECT {column} FROM {table}"))
        connection.execute(text("RESET ROLE"))
    assert result


def _check_insert_permission_granted(engine, role, table, column, value):
    """Check if role has INSERT permission on table.
    Fail if role, table or column does not exist, or value mismatches in datatype.
    """
    with engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        result = connection.execute(text(f"INSERT INTO {table} ({column}) VALUES ({value})"))
        connection.execute(text("RESET ROLE"))
    assert result


def _check_insert_permission_denied(engine, role, table, column, value):
    """Check if role has no INSERT permission on table.
    Fail if role, table or column does not exist.
    """
    with pytest.raises(Exception) as e_info, engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        connection.execute(text(f"INSERT INTO {table} ({column}) VALUES ({value})"))
        connection.execute(text("RESET ROLE"))
    assert f"permission denied for table {table}" in str(e_info)


def _check_update_permission_granted(engine, role, table, column, value, condition):
    """Check if role has UPDATE permission on table.
    Fail if role, table or column does not exist, or value mismatches in datatype.
    """
    with engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        result = connection.execute(
            text(f"UPDATE {table} SET {column} =  {value} WHERE {condition}")
        )
        connection.execute(text("RESET ROLE"))
    assert result


def _check_update_permission_denied(engine, role, table, column, value, condition):
    """Check if role has no UPDATE permission on table.
    Fail if role, table or column does not exist, or value mismatches in datatype.
    """
    with pytest.raises(Exception) as e_info, engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        connection.execute(text(f"UPDATE {table} SET {column} =  {value} WHERE {condition}"))
        connection.execute(text("RESET ROLE"))
    assert f"permission denied for table {table}" in str(e_info)


def _check_delete_permission_granted(engine, role, table, condition):
    """Check if role has DELETE permission on table.
    Fail if role, table or column does not exist, or value mismatches in datatype."""
    with engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        result = connection.execute(text(f"DELETE FROM {table} WHERE {condition}"))  # noqa: S608
        connection.execute(text("RESET ROLE"))
    assert result


def _check_delete_permission_denied(engine, role, table, condition):
    """Check if role has no DELETE permission on table.
    Fail if role, table or column does not exist, or value mismatches in datatype."""
    with pytest.raises(Exception) as e_info, engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        connection.execute(text(f"DELETE FROM {table} WHERE {condition}"))  # noqa: S608
        connection.execute(text("RESET ROLE"))
    assert f"permission denied for table {table}" in str(e_info)


def _check_truncate_permission_granted(engine, role, table):
    """Check if role has TRUNCATE permission on table.
    Fail if role or table does not exist.
    """
    with engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        result = connection.execute(text(f"TRUNCATE {table}"))
        connection.execute(text("RESET ROLE"))
    assert result


def _check_truncate_permission_denied(engine, role, table):
    """Check if role has no TRUNCATE permission on table.
    Fail if role or table does not exist.
    """
    with pytest.raises(Exception) as e_info, engine.begin() as connection:
        connection.execute(text(f'SET ROLE "{role}"'))
        connection.execute(text(f"TRUNCATE {table}"))
        connection.execute(text("RESET ROLE"))
    assert f"permission denied for table {table}" in str(e_info)


def _filter_grant_statements(caplog):
    grants = sorted(
        m.replace("Executed --> ", "")
        for m in caplog.messages
        # Be specific in what is excluded, so unexpected notices can be detected.
        if not m.endswith('" already exists, skipping')
        and not m.startswith("Executed --> REVOKE ")
    )

    # Writes are seen multple times, because they use a single role.
    seen = set()
    seen_twice = {m for m in grants if (" TO write_" not in m) and (m in seen or seen.add(m))}
    newline = "\n"  # Python 3.10 f-string syntax doesn't support \
    assert not seen_twice, f"Duplicate grants: {newline.join(seen_twice)}"

    caplog.clear()
    return grants
