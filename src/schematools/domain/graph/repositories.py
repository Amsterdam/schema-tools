from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol
from urllib.parse import urlparse

import requests
from more_ds.network.url import URL

from schematools.db import catalog as db_catalog
from schematools.domain.graph.objects import (
    AdditionalRelation,
    ContactPoint,
    Dataset,
    DatasetVersion,
    Export,
    ExportFileType,
    Faker,
    Field,
    FieldItems,
    Graph,
    Permission,
    PermissionLevel,
    Profile,
    ProfileDataset,
    ProfileTable,
    Publisher,
    RelationKind,
    RowLevelAuthorisation,
    Scope,
    SemVer,
    Subresource,
    Table,
    TableRelation,
    TableStatus,
    Temporal,
    TemporalDimensionFields,
    VersionStatus,
)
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
from schematools.naming import to_snake_case, toCamelCase

_FIELD_SCHEMA_KEYWORDS = (
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "minLength",
    "maxLength",
    "pattern",
    "minItems",
    "maxItems",
    "uniqueItems",
    "minProperties",
    "maxProperties",
    "default",
    "const",
    "examples",
    "readOnly",
    "writeOnly",
    "deprecated",
    "additionalProperties",
    "contentEncoding",
)


def _metadata(data: dict[str, Any]) -> dict[str, Any]:
    return deepcopy(data.get("metadata", {}))


def _schema_annotations(data: dict[str, Any]) -> dict[str, Any]:
    unit = data.get("unit")
    return {
        "type": data.get("type") or data.get("$ref"),
        "title": data.get("title"),
        "description": data.get("description"),
        "format": data.get("format"),
        "unit": unit["value"] if isinstance(unit, dict) else unit,
        "unit_type": unit.get("type") if isinstance(unit, dict) else None,
        "multipleof": data.get("multipleOf"),
        "enum": tuple(deepcopy(data["enum"])) if data.get("enum") is not None else None,
        "validation": {key: deepcopy(data[key]) for key in _FIELD_SCHEMA_KEYWORDS if key in data},
        "constraints": deepcopy(data.get("constraints", {})),
        "metadata": _metadata(data),
    }


def _snapshot_annotations(data: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": data["type"],
        "title": data["title"],
        "description": data["description"],
        "format": data["format"],
        "unit": data["unit"],
        "unit_type": data["unit_type"],
        "multipleof": data["multipleof"],
        "enum": tuple(data["enum"]) if data["enum"] is not None else None,
        "validation": data["validation"],
        "constraints": data["constraints"],
        "metadata": data["metadata"],
    }


def _field_items(
    data: dict[str, Any] | None,
    annotations: Callable[[dict[str, Any]], dict[str, Any]],
) -> FieldItems | None:
    if data is None:
        return None
    return FieldItems(
        **annotations(data),
        items=_field_items(data.get("items"), annotations),
    )


def _fields(table: Table) -> Iterator[tuple[list[str], Field]]:
    def walk(fields: tuple[Field, ...], parent: list[str]):
        for field in fields:
            path = [*parent, field.id]
            yield path, field
            yield from walk(field.subfields, path)

    return walk(table.fields, [])


class GraphRepository(Protocol):
    def materialize(self) -> Graph: ...

    def clear(self) -> None: ...


@dataclass
class _JsonRepositoryDocuments:
    """Source projections retained by the adapter, never attached to graph nodes."""

    datasets: dict[str, dict[str, Any]]
    version_tables: dict[tuple[str, str], list[dict[str, Any]]]
    publishers: list[dict[str, Any]]
    scopes: list[tuple[str, dict[str, Any]]]
    profiles: list[dict[str, Any]]
    dataset_paths: dict[str, str]
    dataset_locations: dict[str, Path | URL]


@dataclass(frozen=True)
class DatasetSource:
    """Import artifacts, not graph state or catalog authority."""

    path: str
    location: Path | URL


class JsonGraphRepository:
    """Materialize and cache the complete graph from a JSON repository."""

    def __init__(self, repository_root: Path | str | URL, *, dataset_files: Iterable[Path] = ()):
        root = str(repository_root)
        if urlparse(root).scheme in {"http", "https"}:
            location = URL(root)
            if location.rstrip("/").endswith("/datasets"):
                self._dataset_location = location
                self._repository_location = URL(location.rpartition("/datasets")[0])
            else:
                self._repository_location = location
                self._dataset_location = location / "datasets"
            self._profiles_location = self._repository_location / "profiles"
        else:
            path = Path(root).resolve()
            if path.name == "datasets":
                repository_path = path.parent
                self._dataset_location = path
            else:
                repository_path = path
                self._dataset_location = path / "datasets"
            self._repository_location = repository_path
            self._profiles_location = repository_path / "profiles"
            if not self._dataset_location.is_dir():
                if self._dataset_location.exists():
                    raise ValueError(
                        f"Expected a datasets directory, got {self._dataset_location!s}."
                    )
                raise FileNotFoundError(self._dataset_location)

        self._graph: Graph | None = None
        self._sources: Mapping[str, DatasetSource] | None = None
        self._dataset_files = tuple(dataset_files)

    def materialize(self) -> Graph:
        if self._graph is None:
            reader = _JsonRepositoryReader(
                self._repository_location,
                self._dataset_location,
                self._profiles_location,
                self._dataset_files,
            )
            documents = reader.load()
            graph = GraphBuilder.from_schema(documents)
            sources = MappingProxyType(
                {
                    dataset_id: DatasetSource(documents.dataset_paths[dataset_id], location)
                    for dataset_id, location in documents.dataset_locations.items()
                }
            )
            self._graph = graph
            self._sources = sources
        return self._graph

    def dataset_sources(self) -> Mapping[str, DatasetSource]:
        """Return immutable locations and import paths for this materialization."""
        self.materialize()
        assert self._sources is not None  # noqa: S101
        return self._sources

    def clear(self) -> None:
        self._graph = None
        self._sources = None


class DatabaseGraphRepository:
    """Cache the complete catalog definition, not the physical database state."""

    def __init__(self) -> None:
        self._graph: Graph | None = None

    def materialize(self) -> Graph:
        if self._graph is None:
            catalog = db_catalog.Catalog()
            for kind, row_id, snapshot in self._read_catalog():
                if snapshot is None:
                    command = "import_schemas" if kind == "dataset" else f"import_{kind}s"
                    raise ValueError(
                        f"Missing {kind} snapshot {row_id!r}; "
                        f"reimport it from source with {command}."
                    )
                try:
                    data = json.loads(snapshot)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Invalid {kind} snapshot {row_id!r}: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError(
                        f"Invalid {kind} snapshot {row_id!r}: expected a JSON object."
                    )
                catalog.add(kind, data)
            self._graph = materialize_catalog(catalog)
        return self._graph

    def clear(self) -> None:
        self._graph = None

    @staticmethod
    def _read_catalog() -> Iterator[tuple[str, str, str | None]]:
        from django.db.models import TextField, Value
        from django.db.models.functions import Cast

        from schematools.contrib.django.models import Dataset, Profile, Publisher, Scope

        # A single statement gives all node types the same database snapshot,
        # including under PostgreSQL's default READ COMMITTED isolation.
        queries = []
        for kind, model in (
            ("dataset", Dataset),
            ("publisher", Publisher),
            ("scope", Scope),
            ("profile", Profile),
        ):
            expressions: dict[str, Any] = {
                "kind": Value(kind),
                "row_id": Cast("pk", TextField()),
                "snapshot": Cast("graph_snapshot", TextField()),
            }
            queries.append(
                model.objects.order_by()
                .annotate(**expressions)
                .values_list("kind", "row_id", "snapshot")
            )
        return iter(queries[0].union(*queries[1:], all=True))


class _JsonRepositoryReader:
    def __init__(
        self,
        repository_location: Path | URL,
        dataset_location: Path | URL,
        profiles_location: Path | URL,
        dataset_files: tuple[Path, ...] = (),
    ):
        self._repository_location = repository_location
        self._dataset_location = dataset_location
        self._profiles_location = profiles_location
        self._is_url = isinstance(repository_location, URL)
        self._dataset_paths: dict[str, str] = {}
        self._dataset_locations: dict[str, Path | URL] = {}
        self._dataset_files = dataset_files

    def load(self) -> _JsonRepositoryDocuments:
        if not self._is_url:
            for location in (
                self._repository_location / "publishers",
                self._repository_location / "scopes",
                self._profiles_location,
            ):
                if not isinstance(location, Path):
                    raise TypeError("Expected filesystem paths for a local repository.")
                if not location.is_dir():
                    if location.exists():
                        raise ValueError(f"Expected a repository directory, got {location!s}.")
                    raise FileNotFoundError(location)
        datasets, version_tables = self._read_datasets()
        return _JsonRepositoryDocuments(
            datasets,
            version_tables,
            self._read_publishers(),
            self._read_scopes(),
            self._read_profiles(),
            self._dataset_paths,
            self._dataset_locations,
        )

    def _read_json(self, location: Path | URL) -> Any:
        if isinstance(location, URL):
            response = requests.get(str(location), timeout=60)
            if response.status_code == 404:
                raise SchemaObjectNotFound(str(location))
            response.raise_for_status()
            return response.json()

        try:
            with location.open(encoding="utf-8") as stream:
                return json.load(stream)
        except FileNotFoundError as exc:
            raise SchemaObjectNotFound(str(location)) from exc

    def _read_index(self, location: Path | URL) -> Any:
        return self._read_json(location / "index")

    def _read_datasets(
        self,
    ) -> tuple[dict[str, dict[str, Any]], dict[tuple[str, str], list[dict[str, Any]]]]:
        if isinstance(self._dataset_location, URL):
            paths = self._read_index(self._dataset_location)
        else:
            paths = {}
            for path in sorted(self._dataset_location.glob("**/dataset.json")):
                data = self._read_json(path)
                if isinstance(data, dict) and data.get("type") == "dataset":
                    dataset_id = data["id"]
                    if dataset_id in paths:
                        raise ValueError(f"Duplicate dataset id {dataset_id!r}.")
                    paths[dataset_id] = str(path.parent.relative_to(self._dataset_location))

        overrides = {}
        for file in self._dataset_files:
            data = self._read_json(file)
            dataset_id = data["id"]
            overrides[dataset_id] = (file, data)
            if not isinstance(self._dataset_location, Path):
                raise TypeError("Dataset file overrides require a filesystem repository.")
            path = file.parent.relative_to(self._dataset_location)
            paths[dataset_id] = str(path) if str(path) != "." else dataset_id

        datasets: dict[str, dict[str, Any]] = {}
        version_tables: dict[tuple[str, str], list[dict[str, Any]]] = {}
        table_cache: dict[tuple[str, str], dict[str, Any]] = {}
        for indexed_id, relative_path in sorted(paths.items()):
            dataset_location = self._dataset_location / relative_path
            dataset_file = (
                dataset_location / "dataset"
                if isinstance(dataset_location, URL)
                else dataset_location / "dataset.json"
            )
            if indexed_id in overrides:
                dataset_file, dataset = overrides[indexed_id]
                dataset_location = dataset_file.parent
            else:
                dataset = self._read_json(dataset_file)
            dataset_id = dataset["id"]
            if dataset_id in datasets:
                raise ValueError(f"Duplicate dataset id {dataset_id!r}.")
            if indexed_id != dataset_id:
                raise ValueError(
                    f"Dataset index id {indexed_id!r} does not match schema id {dataset_id!r}."
                )
            datasets[dataset_id] = dataset
            self._dataset_paths[dataset_id] = str(relative_path)
            self._dataset_locations[dataset_id] = dataset_file

            for version_id, version in dataset.get("versions", {}).items():
                tables = []
                for table in version.get("tables", []):
                    if "$ref" not in table:
                        tables.append(table)
                        continue

                    table_ref = table["$ref"]
                    cache_key = (dataset_id, table_ref)
                    if cache_key not in table_cache:
                        table_file = dataset_location / table_ref
                        if isinstance(dataset_location, Path):
                            table_file = Path(f"{table_file}.json")
                        try:
                            table_cache[cache_key] = self._read_json(table_file)
                        except SchemaObjectNotFound as exc:
                            raise DatasetTableNotFound(
                                f"Dataset {dataset_id!r} has no table ref {table_ref!r}."
                            ) from exc
                    tables.append(table_cache[cache_key])
                version_tables[(dataset_id, version_id)] = tables

        return datasets, version_tables

    def _read_publishers(self) -> list[dict[str, Any]]:
        location = self._repository_location / "publishers"
        if self._is_url:
            publisher_ids = self._read_index(location)
            return [self._read_json(location / publisher_id) for publisher_id in publisher_ids]

        if not isinstance(location, Path):
            raise TypeError("Expected a filesystem path for a local repository.")
        return [
            self._read_json(path)
            for path in sorted(location.glob("*.json"))
            if path.name not in {"index.json", "publishers.json"}
        ]

    def _read_scopes(self) -> list[tuple[str, dict[str, Any]]]:
        location = self._repository_location / "scopes"
        if self._is_url:
            index = self._read_index(location)
            scopes = [
                (f"scopes/{team}/{scope_id}", self._read_json(location / team / scope_id))
                for team, scope_ids in index.items()
                for scope_id in scope_ids
            ]
        else:
            if not isinstance(location, Path):
                raise TypeError("Expected a filesystem path for a local repository.")
            scopes = [
                (
                    path.relative_to(self._repository_location).with_suffix("").as_posix(),
                    self._read_json(path),
                )
                for path in sorted(location.glob("*/*.json"))
                if path.name != "index.json"
            ]

        seen_ids = set()
        for _ref, scope in scopes:
            normalized_id = to_snake_case(scope["id"].lower())
            if normalized_id in seen_ids:
                raise DuplicateScopeId(
                    f'Scope ID "{scope["id"]}" is already used in another scope.'
                )
            seen_ids.add(normalized_id)
        return scopes

    def _read_profiles(self) -> list[dict[str, Any]]:
        if self._is_url:
            index = self._read_index(self._profiles_location)
            profiles = [
                self._read_json(self._profiles_location / team / profile_id)
                for team, profile_ids in index.items()
                for profile_id in profile_ids
            ]
        else:
            if not isinstance(self._profiles_location, Path):
                raise TypeError("Expected a filesystem path for a local repository.")
            profiles = [
                self._read_json(path)
                for path in sorted(self._profiles_location.glob("**/*.json"))
                if path.name != "index.json"
            ]

        seen_ids = set()
        for profile in profiles:
            profile_id = profile["id"]
            if profile_id in seen_ids:
                raise DuplicateProfileId(
                    f'Profile ID "{profile_id}" is already used in another profile.'
                )
            seen_ids.add(profile_id)
        return profiles


class GraphBuilder:
    """Construct a complete Graph from Schema definitions or a Catalog snapshot."""

    def __init__(self) -> None:
        self.publishers: dict[str, Publisher] = {}
        self.scopes: dict[str, Scope] = {}
        self.datasets: dict[str, Dataset] = {}
        self.tables: dict[tuple[str, str, str], Table] = {}
        self.profiles: list[Profile] = []
        self.scope_aliases: dict[str, Scope] = {}
        self.scope_refs: dict[str, Scope] = {}
        self.table_data: dict[Table, dict[str, Any]] = {}
        self.field_data: dict[Field, dict[str, Any]] = {}

    @classmethod
    def from_schema(cls, documents: _JsonRepositoryDocuments) -> Graph:
        builder = cls()
        builder._read_schema(documents)
        return builder._graph()

    @classmethod
    def from_snapshot(cls, catalog: db_catalog.Catalog) -> Graph:
        builder = cls()
        builder._read_snapshot(deepcopy(catalog))
        return builder._graph()

    def _graph(self) -> Graph:
        return Graph(
            self.datasets.values(),
            publishers=self.publishers.values(),
            scopes=self.scopes.values(),
            profiles=self.profiles,
        )

    def _make_publisher(self, data: dict[str, Any], name: str) -> None:
        self.publishers[data["id"]] = Publisher(data["id"], name, metadata=_metadata(data))

    def _make_scope(
        self,
        data: dict[str, Any],
        *,
        name: str,
        owner: Publisher | None,
        production_package: str,
        non_production_package: str,
    ) -> Scope:
        scope = Scope(
            data["id"],
            name,
            owner,
            production_package,
            non_production_package,
            metadata=_metadata(data),
        )
        self.scopes[scope.id] = scope
        self.scope_aliases[to_snake_case(scope.id.lower())] = scope
        return scope

    def _make_dataset(
        self,
        data: dict[str, Any],
        *,
        default_version_id: str | None,
        scopes: frozenset[Scope],
        publisher: Publisher | None,
        authorization_grantor: str | None,
        date_created: str | None,
        contact_point: dict[str, Any] | None,
    ) -> Dataset:
        dataset = Dataset(
            data["id"],
            default_version_id=default_version_id,
            scopes=scopes,
            publisher=publisher,
            owner=data.get("owner"),
            creator=data.get("creator"),
            authorization_grantor=authorization_grantor,
            date_created=datetime.fromisoformat(date_created.upper()) if date_created else None,
            theme=tuple(data.get("theme", [])),
            keywords=tuple(data.get("keywords", [])),
            contact_point=ContactPoint(contact_point.get("name"), contact_point.get("email"))
            if contact_point is not None
            else None,
            title=data.get("title"),
            description=data.get("description"),
            license=data.get("license"),
            crs=data.get("crs"),
            metadata=_metadata(data),
        )
        self.datasets[dataset.id] = dataset
        return dataset

    def _make_version(
        self,
        dataset: Dataset,
        version_id: str,
        data: dict[str, Any],
        *,
        semantic_version: str | None,
        is_default: bool,
        enable_api: bool,
        enable_geosearch: bool,
        end_support_date: str | None,
        release_date: str | None,
    ) -> DatasetVersion:
        version = DatasetVersion(
            version_id,
            dataset=dataset,
            semantic_version=SemVer(semantic_version) if semantic_version is not None else None,
            status=VersionStatus(data["status"]),
            is_default=is_default,
            enable_api=enable_api,
            enable_geosearch=enable_geosearch,
            end_support_date=date.fromisoformat(end_support_date) if end_support_date else None,
            release_date=date.fromisoformat(release_date) if release_date else None,
            metadata=_metadata(data),
        )
        dataset.versions += (version,)
        return version

    def _make_table(
        self,
        dataset: Dataset,
        data: dict[str, Any],
        *,
        scopes: frozenset[Scope],
        derived_from: Iterable[str],
        min_zoom: int,
        max_zoom: int,
        schema_metadata: dict[str, Any],
        main_geometry_explicit: bool,
    ) -> Table:
        table = Table(
            data["id"],
            dataset=dataset,
            version=SemVer(data["version"]),
            title=data.get("title"),
            description=data.get("description"),
            shortname_override=data.get("shortname"),
            crs_override=data.get("crs"),
            status=TableStatus(data.get("status", "stable").strip()),
            derived_from=tuple(derived_from),
            scopes=scopes,
            min_zoom=min_zoom,
            max_zoom=max_zoom,
            main_geometry_explicit=main_geometry_explicit,
            metadata=_metadata(data),
            schema_metadata=schema_metadata,
        )
        self.tables[(dataset.id, table.id, str(table.version))] = table
        self.table_data[table] = data
        return table

    def _make_field(
        self,
        field_id: str,
        table: Table,
        parent: Field | None,
        data: dict[str, Any],
        *,
        annotations: dict[str, Any],
        required: bool,
        scopes: frozenset[Scope],
        filter_scopes: frozenset[Scope],
        items: FieldItems | None,
        faker: Faker | None,
    ) -> Field:
        field = Field(
            field_id,
            table=table,
            parent_field=parent,
            **annotations,
            shortname_override=data.get("shortname"),
            required=required,
            provenance=data.get("provenance"),
            crs_override=data.get("crs"),
            faker=faker,
            items=items,
            scopes=scopes,
            filter_scopes=filter_scopes,
        )
        self.field_data[field] = data
        return field

    @staticmethod
    def _set_relation(
        field: Field,
        target: Table,
        kind: RelationKind,
        target_fields: tuple[Field, ...] | None,
        *,
        reverse: AdditionalRelation | None,
        loose: bool,
    ) -> None:
        field.relation = TableRelation(target, kind, target_fields, reverse=reverse, loose=loose)

    @staticmethod
    def _make_export(
        version: DatasetVersion,
        name: str,
        table_ids: Iterable[str],
        scopes: frozenset[Scope],
        filetype: ExportFileType,
    ) -> Export:
        return Export(
            name,
            "*" if table_ids == "*" else tuple(table_ids),
            scopes,
            filetype,
            version,
            dataset=version.dataset,
        )

    def _make_profile(self, data: dict[str, Any], scopes: frozenset[Scope]) -> Profile:
        profile = Profile(data["id"], data.get("name"), scopes, metadata=_metadata(data))
        self.profiles.append(profile)
        return profile

    @staticmethod
    def _make_profile_table(
        dataset: ProfileDataset,
        target: Table,
        permission: Permission,
        fields: dict[Field, Permission],
        filtersets: Iterable[Iterable[str]],
    ) -> ProfileTable:
        return ProfileTable(
            target,
            permission,
            fields,
            tuple(tuple(items) for items in filtersets),
            dataset=dataset,
        )

    def _schema_publisher(self, value: Any) -> Publisher | None:
        if value is None:
            return None
        if isinstance(value, dict):
            value = (
                value["$ref"].rstrip("/").rsplit("/", 1)[-1] if "$ref" in value else value["id"]
            )
        if value in self.publishers:
            return self.publishers[value]
        return next(item for item in self.publishers.values() if item.name == value)

    def _schema_scopes(self, value: Any) -> frozenset[Scope]:
        values = value if isinstance(value, list) else [value]
        result = set()
        for item in values:
            if item is None:
                item = "OPENBAAR"
            if isinstance(item, dict):
                if "$ref" in item:
                    ref = item["$ref"].lstrip("/").removesuffix(".json")
                    scope = self.scope_refs.get(ref)
                    item = scope.id if scope is not None else ref.rsplit("/", 1)[-1]
                else:
                    item = item["id"]
            result.add(self.scope_aliases[to_snake_case(item.lower())])
        return frozenset(result)

    def _schema_table_target(self, dataset_id: str, table_id: str) -> Table:
        return next(
            table
            for table in self.datasets[dataset_id].tables
            if to_snake_case(table.id) == to_snake_case(table_id)
        )

    @staticmethod
    def _schema_field_target(table: Table, field_id: str) -> Field:
        for path, field in _fields(table):
            if path == [field_id] or ".".join(path) == field_id:
                return field
            if toCamelCase("_".join(path)) == toCamelCase(field_id.replace(".", "_")):
                return field
        return next(field for path, field in _fields(table) if path[-1] == field_id)

    def _schema_field(
        self,
        table: Table,
        field_id: str,
        data: dict[str, Any],
        required: bool,
        parent: Field | None = None,
    ) -> Field:
        annotations = _schema_annotations(data)
        field_type = annotations["type"]
        items = data.get("items", {}) if field_type == "array" else None
        children = data if field_type == "object" else (items or {})
        faker = data.get("faker")
        if isinstance(faker, str):
            faker = {"name": faker}
        field = self._make_field(
            field_id,
            table,
            parent,
            data,
            annotations=annotations,
            required=required,
            scopes=self._schema_scopes(data.get("auth")),
            filter_scopes=self._schema_scopes(data.get("filterAuth")),
            items=_field_items(items, _schema_annotations),
            faker=Faker(faker["name"], {k: v for k, v in faker.items() if k != "name"})
            if faker is not None
            else None,
        )
        field.subfields = tuple(
            self._schema_field(table, key, child, key in children.get("required", []), field)
            for key, child in children.get("properties", {}).items()
        )
        return field

    def _schema_table(self, dataset: Dataset, data: dict[str, Any]) -> Table:
        schema = data["schema"]
        zoom = data.get("zoom", {"min": 15, "max": 30})
        table = self._make_table(
            dataset,
            data,
            scopes=self._schema_scopes(data.get("auth")),
            derived_from=data.get("derivedFrom", []),
            min_zoom=zoom["min"],
            max_zoom=zoom["max"],
            schema_metadata=_metadata(schema),
            main_geometry_explicit="mainGeometry" in schema,
        )
        table.fields = tuple(
            self._schema_field(table, key, field, key in schema.get("required", []))
            for key, field in schema.get("properties", {}).items()
        )
        identifier = schema.get("identifier", ["id"])
        identifiers = identifier if isinstance(identifier, list) else [identifier]
        table.identifier_fields = tuple(
            self._schema_field_target(table, key) for key in identifiers
        )
        if (
            schema.get("display") == "id"
            and table.has_composite_key
            and not any(field.id == "id" for field in table.fields)
        ):
            table.display_identifier = True
        elif schema.get("display"):
            table.display_field = self._schema_field_target(table, schema["display"])
        if "mainGeometry" in schema:
            table.main_geometry_field = self._schema_field_target(table, schema["mainGeometry"])
        temporal = data.get("temporal")
        if temporal is not None:
            table.temporal = Temporal(
                self._schema_field_target(table, temporal["identifier"]),
                {
                    name: TemporalDimensionFields(
                        self._schema_field_target(table, fields[0]),
                        self._schema_field_target(table, fields[1]),
                    )
                    for name, fields in temporal["dimensions"].items()
                },
            )
        rla = data.get("rowLevelAuth")
        if rla:
            table.rla = RowLevelAuthorisation(
                tuple(self._schema_field_target(table, key) for key in rla["targets"]),
                self._schema_field_target(table, rla["source"]),
                {
                    value.lower() == "true": self._schema_scopes(scopes)
                    for value, scopes in rla["authMap"].items()
                },
            )
        return table

    def _read_schema(self, documents: _JsonRepositoryDocuments) -> None:
        for data in documents.publishers:
            self._make_publisher(data, data.get("name", ""))
        for ref, data in documents.scopes:
            scope = self._make_scope(
                data,
                name=data.get("name", ""),
                owner=self._schema_publisher(data.get("owner")),
                production_package=data.get("accessPackages", {}).get("production", ""),
                non_production_package=data.get("accessPackages", {}).get("nonProduction", ""),
            )
            self.scope_refs[ref.lstrip("/").removesuffix(".json")] = scope
        for data in documents.datasets.values():
            dataset = self._make_dataset(
                data,
                default_version_id=data.get("defaultVersion", "v1"),
                scopes=self._schema_scopes(data.get("auth")),
                publisher=self._schema_publisher(data.get("publisher")),
                authorization_grantor=data.get("authorizationGrantor"),
                date_created=data.get("dateCreated"),
                contact_point=data.get("contactPoint"),
            )
            for version_id, version in data["versions"].items():
                self._make_version(
                    dataset,
                    version_id,
                    version,
                    semantic_version=version.get("version"),
                    is_default=version_id == dataset.default_version,
                    enable_api=version.get("enableAPI", False),
                    enable_geosearch=version.get("enableGeosearch", False),
                    end_support_date=version.get("endSupportDate"),
                    release_date=version.get("releaseDate"),
                )
        for dataset in self.datasets.values():
            for version in dataset.versions:
                members = []
                for data in documents.version_tables[(dataset.id, version.id)]:
                    key = (dataset.id, data["id"], str(SemVer(data["version"])))
                    if key not in self.tables:
                        self._schema_table(dataset, data)
                    members.append(self.tables[key])
                version.tables = tuple(members)
                exports = []
                for export in documents.datasets[dataset.id]["versions"][version.id].get(
                    "exports", []
                ):
                    for scope in export["scopes"]:
                        for filetype in export["filetypes"]:
                            exports.append(
                                self._make_export(
                                    version,
                                    export["name"],
                                    export.get("tables", []),
                                    self._schema_scopes(scope),
                                    filetype,
                                )
                            )
                version.exports = tuple(
                    sorted(
                        exports,
                        key=lambda item: (
                            item.filetype,
                            len(version.tables) if item.table_ids == "*" else len(item.table_ids),
                        ),
                    )
                )
        self._schema_table_links()
        self._schema_relations()
        self._schema_profiles(documents.profiles)

    def _schema_table_links(self) -> None:
        for table, data in self.table_data.items():
            relations = []
            for relation_id, relation in data["schema"].get("additionalRelations", {}).items():
                target = self._schema_table_target(table.dataset.id, relation["table"])
                relations.append(
                    AdditionalRelation(
                        relation_id,
                        table,
                        target,
                        self._schema_field_target(target, relation["field"]),
                        relation.get("format", "summary"),
                        related_dataset=target.dataset,
                    )
                )
            table.additional_relations = tuple(relations)
            subresources = []
            for relation, field_id in data.get("subresources", {}).items():
                _, table_id = relation.split(":")
                target = self._schema_table_target(table.dataset.id, table_id)
                subresources.append(
                    Subresource(target, self._schema_field_target(target, field_id))
                )
            table.subresources = tuple(subresources)

    def _schema_relations(self) -> None:
        for field, data in self.field_data.items():
            if not data.get("relation"):
                continue
            target = self._schema_table_target(*data["relation"].split(":"))
            loose = False
            if target.temporal is not None:
                if field.type in {"string", "integer"} or (
                    field.type == "array" and field.item_type != "object"
                ):
                    loose = True
                else:
                    needed = {target.identifier_fields[0], target.temporal.identifier_field}
                    types = {(toCamelCase(item.id), item.type) for item in needed}
                    available = {
                        (toCamelCase(child.id), child.type)
                        for child in field.subfields
                        if child.format != "date-time"
                    }
                    loose = not types <= available
            related = (
                tuple(
                    self._schema_field_target(target, child.id)
                    for child in field.subfields
                    if child.format not in {"date", "date-time"}
                )
                if field.type == "object"
                else target.identifier_fields[:1]
                if loose
                else target.identifier_fields
            )
            identifier_part = field.parent_field is None and (
                field.id == "id" or field in field.table.identifier_fields
            )
            reverse = next(
                (
                    item
                    for item in target.additional_relations
                    if item.related_table is field.table and item.related_field is field
                ),
                None,
            )
            self._set_relation(
                field,
                target,
                RelationKind.MANY_TO_MANY
                if field.type == "array"
                else RelationKind.ONE_TO_ONE
                if identifier_part
                else RelationKind.ONE_TO_MANY,
                related,
                reverse=reverse,
                loose=loose,
            )
        for table in self.tables.values():
            table.related_datasets = tuple(
                self.datasets[dataset_id]
                for dataset_id in sorted(
                    {
                        field.relation.target.dataset.id
                        for _, field in _fields(table)
                        if field.relation is not None
                    }
                )
            )
            geometry = table.main_geometry_field
            if geometry is not None and geometry.relation is not None:
                table.related_main_geometry_field = geometry.relation.target.main_geometry_field

    def _schema_profiles(self, definitions: list[dict[str, Any]]) -> None:
        for data in definitions:
            profile = self._make_profile(data, self._schema_scopes(data.get("scopes")))
            name = data.get("name") or profile.id
            datasets = {}
            for dataset_id, rule in data.get("datasets", {}).items():
                dataset = ProfileDataset(
                    self.datasets[dataset_id],
                    Permission.from_string(
                        rule.get("permissions"), source=f"profiles[{dataset_id}].dataset"
                    ),
                    profile=profile,
                )
                tables = {}
                for table_id, table_rule in rule.get("tables", {}).items():
                    target = self._schema_table_target(dataset_id, table_id)
                    source = f"profiles[{name}].datasets.{dataset_id}.tables.{table_id}"
                    fields = {
                        self._schema_field_target(target, field_id): Permission.from_string(
                            permission, source=f"{source}.fields.{field_id}"
                        )
                        for field_id, permission in table_rule.get("fields", {}).items()
                    }
                    permission = (
                        Permission.from_string(table_rule["permissions"], source=source)
                        if table_rule.get("permissions")
                        else Permission(
                            PermissionLevel.SUBOBJECTS_ONLY, source=f"{source}.fields.*"
                        )
                    )
                    tables[target.id] = self._make_profile_table(
                        dataset,
                        target,
                        permission,
                        fields,
                        table_rule.get("mandatoryFilterSets", []),
                    )
                dataset.tables = tables
                datasets[dataset_id] = dataset
            profile.datasets = datasets

    def _snapshot_publisher(self, publisher_id: str | None) -> Publisher | None:
        if publisher_id is None:
            return None
        try:
            return self.publishers[publisher_id]
        except KeyError:
            raise PublisherNotFound(
                f"Publisher {publisher_id!r} is absent from the catalog."
            ) from None

    def _snapshot_scopes(self, ids: list[str]) -> frozenset[Scope]:
        try:
            return frozenset(self.scopes[scope_id] for scope_id in ids)
        except KeyError as exc:
            raise ScopeNotFound(f"Scope {exc.args[0]!r} is absent from the catalog.") from None

    def _snapshot_dataset(self, dataset_id: str) -> Dataset:
        try:
            return self.datasets[dataset_id]
        except KeyError:
            raise DatasetNotFound(f"Dataset {dataset_id!r} is absent from the catalog.") from None

    def _snapshot_table_target(self, ref: list[str]) -> Table:
        dataset_id, table_id, version = ref
        try:
            return self.tables[(dataset_id, table_id, version)]
        except KeyError:
            raise DatasetTableNotFound(f"Table {ref!r} is absent from the catalog.") from None

    def _snapshot_field_target(self, ref: list[Any]) -> Field:
        table_ref, path = ref
        node = self._snapshot_table_target(table_ref).get_field_by_id(path[0])
        for field_id in path[1:]:
            node = node.get_field_by_id(field_id)
        return node

    def _snapshot_field(
        self, data: dict[str, Any], table: Table, parent: Field | None = None
    ) -> Field:
        faker = data["faker"]
        node = self._make_field(
            data["id"],
            table,
            parent,
            data,
            annotations=_snapshot_annotations(data),
            required=data["required"],
            faker=Faker(faker["name"], faker["properties"]) if faker is not None else None,
            items=_field_items(data["items"], _snapshot_annotations),
            scopes=self._snapshot_scopes(data["scopes"]),
            filter_scopes=self._snapshot_scopes(data["filter_scopes"]),
        )
        node.subfields = tuple(
            self._snapshot_field(child, table, node) for child in data["fields"]
        )
        return node

    @staticmethod
    def _snapshot_permission(data: dict[str, Any]) -> Permission:
        return Permission(PermissionLevel[data["level"]], data["sub_value"], data["source"])

    def _read_snapshot(self, catalog: db_catalog.Catalog) -> None:
        for record in catalog.publishers.values():
            data = record["publisher"]
            self._make_publisher(data, data["name"])
        for record in catalog.scopes.values():
            data = record["scope"]
            self._make_scope(
                data,
                name=data["name"],
                owner=self._snapshot_publisher(data["owner"]),
                production_package=data["production_package"],
                non_production_package=data["non_production_package"],
            )
        for record in catalog.datasets.values():
            data = record["dataset"]
            self._make_dataset(
                data,
                default_version_id=data["default_version"],
                scopes=self._snapshot_scopes(data["scopes"]),
                publisher=self._snapshot_publisher(data["publisher"]),
                authorization_grantor=data["authorization_grantor"],
                date_created=data["date_created"],
                contact_point=data["contact_point"],
            )
        for dataset_id, record in catalog.datasets.items():
            for data in record["tables"]:
                key = (dataset_id, data["id"], str(SemVer(data["version"])))
                if key in self.tables:
                    raise ValueError(f"Duplicate table definition {key!r} in catalog.")
                table = self._make_table(
                    self._snapshot_dataset(dataset_id),
                    data,
                    scopes=self._snapshot_scopes(data["scopes"]),
                    derived_from=data["derived_from"],
                    max_zoom=data["max_zoom"],
                    min_zoom=data["min_zoom"],
                    schema_metadata=data["schema_metadata"],
                    main_geometry_explicit=data["main_geometry_explicit"],
                )
                table.fields = tuple(
                    self._snapshot_field(field, table) for field in data["fields"]
                )
        self._snapshot_table_links()
        self._snapshot_relations()
        for dataset_id, record in catalog.datasets.items():
            dataset = self._snapshot_dataset(dataset_id)
            for data in record["dataset"]["versions"]:
                version = self._make_version(
                    dataset,
                    data["id"],
                    data,
                    semantic_version=data["semantic_version"],
                    is_default=data["is_default"],
                    enable_api=data["enable_api"],
                    enable_geosearch=data["enable_geosearch"],
                    end_support_date=data["end_support_date"],
                    release_date=data["release_date"],
                )
                version.tables = tuple(
                    self._snapshot_table_target([dataset_id, *ref]) for ref in data["tables"]
                )
                version.exports = tuple(
                    self._make_export(
                        version,
                        export["name"],
                        export["tables"],
                        self._snapshot_scopes(export["scopes"]),
                        export["filetype"],
                    )
                    for export in data["exports"]
                )
            dataset.get_version(dataset.default_version)
        self._snapshot_profiles(catalog)

    def _snapshot_table_links(self) -> None:
        for table, data in self.table_data.items():
            table.identifier_fields = tuple(
                self._snapshot_field_target(ref) for ref in data["identifiers"]
            )
            table.display_field = (
                self._snapshot_field_target(data["display"])
                if data["display"] is not None
                else None
            )
            table.display_identifier = data.get("display_identifier", False)
            temporal = data["temporal"]
            if temporal is not None:
                table.temporal = Temporal(
                    self._snapshot_field_target(temporal["identifier"]),
                    {
                        name: TemporalDimensionFields(
                            self._snapshot_field_target(start), self._snapshot_field_target(end)
                        )
                        for name, start, end in temporal["dimensions"]
                    },
                )
            table.main_geometry_field = (
                self._snapshot_field_target(data["main_geometry"])
                if data["main_geometry"] is not None
                else None
            )
            table.related_main_geometry_field = (
                self._snapshot_field_target(data["related_main_geometry"])
                if data["related_main_geometry"] is not None
                else None
            )
            table.related_datasets = tuple(
                self._snapshot_dataset(item) for item in data["related_datasets"]
            )
            table.subresources = tuple(
                Subresource(
                    self._snapshot_table_target(target), self._snapshot_field_target(field)
                )
                for target, field in data["subresources"]
            )
            table.additional_relations = tuple(
                AdditionalRelation(
                    relation["id"],
                    table,
                    self._snapshot_table_target(relation["target"]),
                    self._snapshot_field_target(relation["field"]),
                    relation["format"],
                    related_dataset=self._snapshot_table_target(relation["target"]).dataset,
                )
                for relation in data["additional_relations"]
            )
            rla = data["rla"]
            if rla is not None:
                table.rla = RowLevelAuthorisation(
                    tuple(self._snapshot_field_target(ref) for ref in rla["targets"]),
                    self._snapshot_field_target(rla["source"]),
                    {value: self._snapshot_scopes(scopes) for value, scopes in rla["auth_map"]},
                )

    def _snapshot_relations(self) -> None:
        for field, data in self.field_data.items():
            relation = data["relation"]
            if relation is not None:
                reverse = relation["reverse"]
                reverse_node = None
                if reverse is not None:
                    reverse_node = next(
                        (
                            item
                            for item in self._snapshot_table_target(
                                reverse[0]
                            ).additional_relations
                            if item.id == reverse[1]
                        ),
                        None,
                    )
                    if reverse_node is None:
                        raise DatasetFieldNotFound(
                            f"Reverse relation {reverse!r} is absent from the catalog."
                        )
                self._set_relation(
                    field,
                    self._snapshot_table_target(relation["target"]),
                    RelationKind(relation["kind"]),
                    tuple(self._snapshot_field_target(ref) for ref in relation["target_fields"])
                    if relation["target_fields"] is not None
                    else None,
                    reverse=reverse_node,
                    loose=relation["loose"],
                )

    def _snapshot_profiles(self, catalog: db_catalog.Catalog) -> None:
        for record in catalog.profiles.values():
            data = record["profile"]
            profile = self._make_profile(data, self._snapshot_scopes(data["scopes"]))
            datasets = {}
            for rule in data["datasets"]:
                dataset_rule = ProfileDataset(
                    self._snapshot_dataset(rule["target"]),
                    self._snapshot_permission(rule["permissions"]),
                    profile=profile,
                )
                tables = {}
                for table in rule["tables"]:
                    target = self._snapshot_table_target(table["target"])
                    tables[target.id] = self._make_profile_table(
                        dataset_rule,
                        target,
                        self._snapshot_permission(table["permissions"]),
                        {
                            self._snapshot_field_target(ref): self._snapshot_permission(permission)
                            for ref, permission in table["fields"]
                        },
                        table["mandatory_filtersets"],
                    )
                dataset_rule.tables = tables
                datasets[dataset_rule.id] = dataset_rule
            profile.datasets = datasets


def materialize_catalog(catalog: db_catalog.Catalog) -> Graph:
    """Resolve all catalog references eagerly; never consult sources or ORM state."""
    return GraphBuilder.from_snapshot(catalog)
