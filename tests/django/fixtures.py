"""Extra fixtures for Django-based tests."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from django.core.management import call_command as django_command

from schematools.contrib.django.factories import remove_dynamic_models
from schematools.contrib.django.models import Dataset, Profile
from schematools.naming import to_snake_case
from schematools.types import DatasetSchema, ProfileSchema, Scope
from tests.test_graph_repository import _write_json


def _fixture_dataset(path):
    data = json.loads(path.read_text())
    for version in data["versions"].values():
        version["tables"] = [
            json.loads((path.parent / f"{table['$ref']}.json").read_text())
            if "$ref" in table
            else table
            for table in version["tables"]
        ]
    return data


def _fixture_nodes(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _fixture_nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from _fixture_nodes(child)


def _fixture_id(value):
    if not isinstance(value, dict):
        return value
    return value["$ref"].rsplit("/", 1)[-1] if "$ref" in value else value["id"]


@pytest.fixture
def call_command(tmp_path, here):
    """Run schema-import tests against a complete, isolated schema repository.

    ``import_schemas`` imports a repository, not a set of unrelated dataset files:
    it needs the complete authored collection to resolve relations and reconcile
    datasets that are absent from the source. These regressions start from the
    smaller dataset-file fixtures, so this wrapper gathers the requested datasets
    and their relation targets into a temporary repository, adds the minimal
    publisher and scope documents they reference, and runs the command there.
    Other management commands are passed through to Django unchanged.
    """
    root = tmp_path / "schemas"
    documents = {}

    def run(name, *args, **options):
        if name != "import_schemas":
            return django_command(name, *args, **options)
        flags = []
        for path in args:
            if isinstance(path, str) and path.startswith("--"):
                flags.append(path)
                continue
            data = _fixture_dataset(Path(path))
            documents[data["id"]] = data
        pending = list(documents.values())
        seen = set()
        while pending:
            data = pending.pop()
            if data["id"] in seen:
                continue
            seen.add(data["id"])
            for node in _fixture_nodes(data):
                if "relation" not in node:
                    continue
                target = node["relation"].split(":")[0]
                if target not in documents:
                    directory = here / "files" / "datasets" / target
                    path = (
                        directory / "dataset.json"
                        if directory.is_dir()
                        else directory.with_suffix(".json")
                    )
                    documents[target] = _fixture_dataset(path)
                    pending.append(documents[target])
        scopes = {"OPENBAAR"}
        publishers = set()
        for data in documents.values():
            publisher = data.get("publisher")
            if publisher is not None:
                publishers.add(_fixture_id(publisher))
            for node in _fixture_nodes(data):
                for key in ("auth", "filterAuth"):
                    values = node.get(key, [])
                    for scope in values if isinstance(values, list) else [values]:
                        scopes.add(_fixture_id(scope))
            _write_json(root / "datasets" / data["id"] / "dataset.json", data)
        for publisher in publishers:
            _write_json(
                root / "publishers" / f"{publisher}.json", {"id": publisher, "name": publisher}
            )
        for scope in scopes:
            _write_json(
                root / "scopes" / "test" / f"{to_snake_case(scope)}.json",
                {"id": scope, "name": scope},
            )
        (root / "profiles").mkdir(exist_ok=True)
        for kind in ("publisher", "scope"):
            django_command(f"import_{kind}s", schema_url=root)
        return django_command(name, root, *flags, **options)

    return run


# In test files we use a lot of non-existent scopes, so instead of writing scope
# json files we monkeypatch this method.
@pytest.fixture(autouse=True)
def patch_find_scope_by_id(monkeypatch):
    monkeypatch.setattr(DatasetSchema, "_find_scope_by_id", Scope.from_string)


@pytest.fixture(autouse=True)
def _remove_dynamic_models():
    """Make sure after each test that the dynamic models are removed.
    This avoids stale test data, that could break relationships.
    """
    yield
    remove_dynamic_models()


@pytest.fixture
def profile_verkeer_medewerker(profile_verkeer_medewerker_schema) -> Profile:
    """Fixture for medewerker profile."""
    return Profile.create_for_schema(profile_verkeer_medewerker_schema)


@pytest.fixture
def profile_brk_encoded(profile_brk_encoded_schema) -> Profile:
    """Fixture for brk read only profile."""
    return Profile.create_for_schema(profile_brk_encoded_schema)


@pytest.fixture
def profile_brk_read_id(profile_brk_read_id_schema) -> Profile:
    """Fixture for brk full access profile."""
    return Profile.create_for_schema(profile_brk_read_id_schema)


@pytest.fixture
def kadastraleobjecten_dataset(kadastraleobjecten_schema: DatasetSchema) -> Dataset:
    """Fixture for kadastraleobjecten dataset."""
    return Dataset.create_for_schema(kadastraleobjecten_schema)


@pytest.fixture
def brp_rname_profile(brp_rname_profile_schema: ProfileSchema) -> Profile:
    """The persistent database profile object based on a downlaoded schema definition."""
    return Profile.create_for_schema(brp_rname_profile_schema)


@pytest.fixture
def aardgasverbruik_dataset(aardgasverbruik_schema: DatasetSchema) -> Dataset:
    """Create Aardgasverbruik dataset."""
    return Dataset.create_for_schema(aardgasverbruik_schema)


@pytest.fixture
def afval_dataset(afval_schema: DatasetSchema) -> Dataset:
    """Create Afvalwegingen dataset."""
    return Dataset.create_for_schema(afval_schema)


@pytest.fixture
def afvalwegingen_dataset(afvalwegingen_schema: DatasetSchema) -> Dataset:
    """Create Afvalwegingen dataset."""
    return Dataset.create_for_schema(afvalwegingen_schema)


@pytest.fixture
def brk_dataset(brk_schema: DatasetSchema) -> Dataset:
    """Create full BRK virtual Databset."""
    dataset = Dataset.create_for_schema(brk_schema)
    dataset.enable_db = False
    dataset.save()
    return dataset


@pytest.fixture
def nap_dataset(nap_schema: DatasetSchema) -> Dataset:
    """Create NAP dataset."""
    return Dataset.create_for_schema(nap_schema)


@pytest.fixture
def gebieden_dataset(gebieden_schema: DatasetSchema) -> Dataset:
    """Create gebieden dataset. DO NOT USE TOGETHER WITH ggwgebieden_dataset."""
    return Dataset.create_for_schema(gebieden_schema)


@pytest.fixture
def ggwgebieden_dataset(ggwgebieden_schema: DatasetSchema) -> Dataset:
    """Create ggwgebieden dataset. DO NOT USE TOGETHER WITH gebieden_dataset."""
    return Dataset.create_for_schema(ggwgebieden_schema)


@pytest.fixture
def hr_dataset(hr_schema: DatasetSchema) -> Dataset:
    """Create HR dataset."""
    return Dataset.create_for_schema(hr_schema)


@pytest.fixture
def meetbouten_dataset(meetbouten_schema: DatasetSchema) -> Dataset:
    """Create Meetbouten dataset."""
    return Dataset.create_for_schema(meetbouten_schema)


@pytest.fixture
def fietspaaltjes_dataset(fietspaaltjes_schema: DatasetSchema) -> Dataset:
    """Create Fietspaaltjes dataset."""
    return Dataset.create_for_schema(fietspaaltjes_schema)


@pytest.fixture
def meldingen_dataset(meldingen_schema: DatasetSchema) -> Dataset:
    """Create Meldingen dataset."""
    return Dataset.create_for_schema(meldingen_schema)


@pytest.fixture
def parkeervakken_dataset(parkeervakken_schema: DatasetSchema) -> Dataset:
    """Create Parkeervakken dataset."""
    return Dataset.create_for_schema(parkeervakken_schema)


@pytest.fixture
def verblijfsobjecten_dataset(verblijfsobjecten_schema: DatasetSchema) -> Dataset:
    """Create Verblijfsobjecten dataset."""
    return Dataset.create_for_schema(verblijfsobjecten_schema)


@pytest.fixture
def woningbouwplannen_dataset(woningbouwplannen_schema: DatasetSchema) -> Dataset:
    """Create Woning Bouw Plannen dataset."""
    return Dataset.create_for_schema(woningbouwplannen_schema)


@pytest.fixture
def metaschemav3_dataset(metaschemav3_schema: DatasetSchema) -> Dataset:
    """Create Metaschema v3 dataset."""
    return Dataset.create_for_schema(metaschemav3_schema)


@pytest.fixture
def gebieden_export_dataset(gebieden_export_schema: DatasetSchema) -> Dataset:
    """Create Gebieden export dataset."""
    return Dataset.create_for_schema(gebieden_export_schema)


@pytest.fixture
def dataset_library(
    gebieden_schema: DatasetSchema,
    parkeervakken_schema: DatasetSchema,
    afval_schema: DatasetSchema,
) -> dict[str, Dataset]:
    """Create a dataset library"""
    gebieden = Dataset.create_for_schema(gebieden_schema)
    afval = Dataset.create_for_schema(afval_schema)
    parkeervakken = Dataset.create_for_schema(parkeervakken_schema)
    return {
        "gebieden": gebieden,
        "afval": afval,
        "parkeervakken": parkeervakken,
    }
