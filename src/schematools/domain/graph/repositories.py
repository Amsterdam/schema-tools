from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Protocol
from urllib.parse import urlparse

import requests
from dateutil.parser import isoparse
from more_ds.network.url import URL

from schematools.domain.graph.objects import (
    AdditionalRelation,
    ContactPoint,
    Dataset,
    DatasetVersion,
    Export,
    Faker,
    Field,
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


class GraphRepository(Protocol):
    def materialize(self) -> Graph: ...

    def clear(self) -> None: ...


@dataclass
class JsonRepositoryDocuments:
    """Source projections retained by the adapter, never attached to graph nodes."""

    datasets: dict[str, dict[str, Any]]
    version_tables: dict[tuple[str, str], list[dict[str, Any]]]
    publishers: list[dict[str, Any]]
    scopes: list[tuple[str, dict[str, Any]]]
    profiles: list[dict[str, Any]]
    dataset_paths: dict[str, str]
    dataset_locations: dict[str, Path | URL]

    def dataset_snapshot(self, dataset_id: str) -> dict[str, Any]:
        dataset = self.datasets[dataset_id]
        tables = {}
        for version_id, version in dataset["versions"].items():
            for declaration, table in zip(
                version["tables"], self.version_tables[(dataset_id, version_id)], strict=True
            ):
                if "$ref" in declaration:
                    tables[declaration["$ref"]] = table
        return deepcopy({"formatVersion": 1, "dataset": dataset, "tables": tables})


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
        self._documents: JsonRepositoryDocuments | None = None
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
            self._graph = _GraphMaterializer(
                documents.datasets,
                documents.version_tables,
                documents.publishers,
                documents.scopes,
                documents.profiles,
            ).materialize()
            self._documents = documents
        return self._graph

    def documents(self) -> JsonRepositoryDocuments:
        """Return the input projections of the successfully materialized snapshot."""
        self.materialize()
        assert self._documents is not None  # noqa: S101
        return self._documents

    def clear(self) -> None:
        self._graph = None
        self._documents = None


class DatabaseGraphRepository:
    """Cache the complete catalog definition, not the physical database state."""

    def __init__(self) -> None:
        self._graph: Graph | None = None

    def materialize(self) -> Graph:
        if self._graph is None:
            datasets = {}
            version_tables = {}
            publishers = []
            scopes = []
            profiles = []
            seen_ids: set[tuple[str, str]] = set()
            for kind, row_id, encoded, snapshot, scope_ref in self._read_catalog():
                try:
                    data = json.loads(snapshot if snapshot is not None else encoded)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Invalid {kind} snapshot {row_id!r}: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError(
                        f"Invalid {kind} snapshot {row_id!r}: expected a JSON object."
                    )
                if kind == "dataset":
                    tables = {}
                    if snapshot is not None:
                        if (
                            data.get("formatVersion") != 1
                            or not isinstance(data.get("dataset"), dict)
                            or not isinstance(data.get("tables"), dict)
                        ):
                            raise ValueError(
                                f"Invalid dataset snapshot {row_id!r}: expected formatVersion "
                                "1 with dataset and tables objects."
                            )
                        tables = data["tables"]
                        data = data["dataset"]
                    self._check_duplicate("dataset", data, seen_ids)
                    datasets[data["id"]] = data
                    legacy_table_keys = set()
                    for version_id, version in data["versions"].items():
                        resolved_tables = []
                        for table in version["tables"]:
                            if "$ref" in table:
                                try:
                                    table = tables[table["$ref"]]
                                except KeyError as exc:
                                    raise DatasetTableNotFound(
                                        f"Dataset {data['id']!r} version {version_id!r} "
                                        f"has no stored table ref {table['$ref']!r}."
                                    ) from exc
                            if snapshot is None:
                                table_key = (table["id"], table["version"])
                                if table_key in legacy_table_keys:
                                    raise ValueError(
                                        f"Dataset {data['id']!r} table {table['id']!r} "
                                        "has unrecoverable legacy table identity; "
                                        "reimport with graph_snapshot."
                                    )
                                legacy_table_keys.add(table_key)
                            resolved_tables.append(table)
                        version_tables[(data["id"], version_id)] = resolved_tables
                elif kind == "publisher":
                    self._check_duplicate(kind, data, seen_ids)
                    publishers.append(data)
                elif kind == "scope":
                    self._check_duplicate(kind, data, seen_ids)
                    scopes.append((scope_ref or data["id"], data))
                else:
                    self._check_duplicate(kind, data, seen_ids)
                    profiles.append(data)
            self._graph = _GraphMaterializer(
                datasets, version_tables, publishers, scopes, profiles
            ).materialize()
        return self._graph

    def clear(self) -> None:
        self._graph = None

    @staticmethod
    def _check_duplicate(kind: str, data: dict[str, Any], seen_ids: set[tuple[str, str]]) -> None:
        key = (
            kind,
            to_snake_case(data["id"].lower()) if kind == "scope" else data["id"],
        )
        if key in seen_ids:
            error = {"scope": DuplicateScopeId, "profile": DuplicateProfileId}.get(
                kind, ValueError
            )
            raise error(f"Duplicate {kind} id {data['id']!r} in catalog snapshots.")
        seen_ids.add(key)

    @staticmethod
    def _read_catalog() -> Iterator[tuple[str, str, str, str | None, str | None]]:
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
                "snapshot": (
                    Cast("graph_snapshot", TextField())
                    if kind == "dataset"
                    else Value(None, output_field=TextField())
                ),
                "source_ref": (
                    Cast("schema_ref", TextField())
                    if kind == "scope"
                    else Value(None, output_field=TextField())
                ),
            }
            queries.append(
                model.objects.order_by()
                .annotate(**expressions)
                .values_list("kind", "row_id", "schema_data", "snapshot", "source_ref")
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

    def load(self) -> JsonRepositoryDocuments:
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
        return JsonRepositoryDocuments(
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


class _GraphMaterializer:
    def __init__(
        self,
        datasets: dict[str, dict[str, Any]],
        version_tables: dict[tuple[str, str], list[dict[str, Any]]],
        publishers: list[dict[str, Any]],
        scopes: list[tuple[str, dict[str, Any]]],
        profiles: list[dict[str, Any]],
    ):
        self._dataset_data = datasets
        self._version_tables = version_tables
        self._publisher_data = publishers
        self._scope_data = scopes
        self._profile_data = profiles
        self._datasets: dict[str, Dataset] = {}
        self._publishers: dict[str, Publisher] = {}
        self._scopes: dict[str, Scope] = {}
        self._scope_aliases: dict[str, Scope] = {}
        self._scope_ref_aliases: dict[str, Scope] = {}
        self._tables: dict[tuple[str, str, str], Table] = {}
        self._table_schemas: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._field_data: dict[int, dict[str, Any]] = {}
        self._field_names: dict[int, str] = {}
        self._additional_relation_data: dict[tuple[int, str], dict[str, Any]] = {}
        self._additional_relations: dict[tuple[int, str], AdditionalRelation] = {}

    def materialize(self) -> Graph:
        self._publishers = {
            schema["id"]: Publisher(
                schema["id"],
                schema.get("name", ""),
                metadata=self._metadata(schema),
            )
            for schema in self._publisher_data
        }
        self._scopes = {
            schema["id"]: self._make_scope(schema) for _ref, schema in self._scope_data
        }
        self._scope_ref_aliases = {
            ref: self._scopes[schema["id"]] for ref, schema in self._scope_data
        }
        self._scope_ref_aliases.update(
            {
                alias: self._scopes[schema["id"]]
                for ref, schema in self._scope_data
                for alias in {
                    ref.rsplit("/", 1)[-1],
                    ref.rsplit("/", 1)[-1] + ".json",
                }
            }
        )
        self._index_scope_aliases()

        self._make_datasets()
        self._make_versions_and_tables()
        self._make_table_contents()
        self._make_relations()
        profiles = self._make_profiles()

        return Graph(
            self._datasets.values(),
            publishers=self._publishers.values(),
            scopes=self._scopes.values(),
            profiles=profiles,
        )

    @staticmethod
    def _metadata(data: Mapping[str, Any]) -> Mapping[str, Any]:
        metadata = data.get("metadata", {})
        return metadata if isinstance(metadata, Mapping) else {}

    def _make_scope(self, schema: dict[str, Any]) -> Scope:
        owner_ref = schema.get("owner", {}).get("$ref")
        owner = None
        if owner_ref:
            publisher_id = owner_ref.rstrip("/").split("/")[-1]
            try:
                owner = self._publishers[publisher_id]
            except KeyError:
                raise PublisherNotFound(
                    f"Publisher {publisher_id!r} referenced by scope {schema['id']!r} "
                    "is not in this repository."
                ) from None
        return Scope(
            schema["id"],
            schema.get("name", ""),
            owner,
            schema.get("accessPackages", {}).get("production", ""),
            schema.get("accessPackages", {}).get("nonProduction", ""),
            metadata=self._metadata(schema),
        )

    def _index_scope_aliases(self) -> None:
        for scope in self._scopes.values():
            for alias in (scope.id, scope.id.lower(), to_snake_case(scope.id.lower())):
                self._scope_aliases[alias] = scope

    def _scope(self, value: Any, *, default_public: bool = True) -> Scope:
        if value is None:
            if default_public:
                value = "OPENBAAR"
            else:
                raise ScopeNotFound("A required scope reference is missing.")
        if isinstance(value, Mapping):
            if "$ref" in value:
                scope_ref = str(value["$ref"])
                normalized_ref = scope_ref.lstrip("/").removesuffix(".json")
                scope = self._scope_ref_aliases.get(scope_ref) or self._scope_ref_aliases.get(
                    normalized_ref
                )
                if scope is None:
                    scope = self._scope_aliases.get(scope_ref.rstrip("/").split("/")[-1])
                if scope is None:
                    raise ScopeNotFound(
                        f"Scope reference {scope_ref!r} is not in this repository."
                    )
                return scope
            elif "id" in value:
                value = value["id"]
            else:
                raise ScopeNotFound(f"Invalid scope reference {value!r}.")
        if not isinstance(value, str):
            raise ScopeNotFound(f"Invalid scope reference {value!r}.")
        try:
            return (
                self._scope_aliases[value]
                if value in self._scope_aliases
                else (self._scope_aliases[to_snake_case(value.lower())])
            )
        except KeyError:
            raise ScopeNotFound(f"Scope {value!r} is not in this repository.") from None

    def _scopes_for(self, value: Any) -> frozenset[Scope]:
        if value is None:
            return frozenset({self._scope(None)})
        if isinstance(value, list | tuple | set | frozenset):
            return frozenset(self._scope(item) for item in value)
        return frozenset({self._scope(value)})

    def _publisher(self, schema: dict[str, Any]) -> Publisher | None:
        raw = schema.get("publisher")
        if raw is None:
            return None
        if isinstance(raw, Mapping):
            publisher_ref = raw.get("$ref")
            publisher_id = (
                str(publisher_ref).rstrip("/").split("/")[-1] if publisher_ref else raw.get("id")
            )
        else:
            publisher_id = raw
        if publisher_id in self._publishers:
            return self._publishers[publisher_id]
        if isinstance(publisher_id, str):
            matches = [
                publisher
                for publisher in self._publishers.values()
                if publisher.name == publisher_id
            ]
            if len(matches) == 1:
                return matches[0]
        raise PublisherNotFound(
            f"Publisher {publisher_id!r} referenced by dataset {schema['id']!r} "
            "is not in this repository."
        )

    def _make_datasets(self) -> None:
        for schema in self._dataset_data.values():
            contact_point = schema.get("contactPoint")
            self._datasets[schema["id"]] = Dataset(
                schema["id"],
                default_version_id=schema.get("defaultVersion", "v1"),
                scopes=self._scopes_for(schema.get("auth")),
                publisher=self._publisher(schema),
                owner=schema.get("owner"),
                creator=schema.get("creator"),
                authorization_grantor=schema.get("authorizationGrantor"),
                date_created=(
                    isoparse(schema["dateCreated"]) if "dateCreated" in schema else None
                ),
                theme=tuple(schema.get("theme", ())),
                keywords=tuple(schema.get("keywords", ())),
                contact_point=(
                    ContactPoint(
                        name=contact_point.get("name"),
                        email=contact_point.get("email"),
                    )
                    if contact_point is not None
                    else None
                ),
                title=schema.get("title"),
                description=schema.get("description"),
                license=schema.get("license"),
                crs=schema.get("crs"),
                metadata=self._metadata(schema),
            )

    def _make_versions_and_tables(self) -> None:
        tables_by_schema_identity: dict[int, Table] = {}
        for dataset_id, schema in self._dataset_data.items():
            dataset = self._datasets[dataset_id]
            versions = []
            for version_id, version_schema in schema.get("versions", {}).items():
                default_version = schema.get("defaultVersion", "v1")
                domain_version = DatasetVersion(
                    version_id,
                    dataset=dataset,
                    semantic_version=(
                        SemVer(version_schema["version"]) if "version" in version_schema else None
                    ),
                    status=VersionStatus(version_schema["status"]),
                    is_default=version_id == default_version,
                    enable_api=bool(version_schema.get("enableAPI")),
                    enable_geosearch=bool(version_schema.get("enableGeosearch", False)),
                    end_support_date=self._schema_date(version_schema.get("endSupportDate")),
                    release_date=self._schema_date(version_schema.get("releaseDate")),
                    metadata=self._metadata(version_schema),
                )
                versions.append(domain_version)

                table_schemas = self._version_tables[(dataset_id, version_id)]
                for table_schema in table_schemas:
                    key = (dataset_id, version_id, table_schema["id"])
                    if key in self._tables:
                        raise DatasetTableNotFound(
                            f"Duplicate table {table_schema['id']!r} in {dataset_id!r} "
                            f"version {version_id!r}."
                        )
                    table = tables_by_schema_identity.get(id(table_schema))
                    if table is None:
                        table = self._make_table_base(dataset, table_schema)
                        tables_by_schema_identity[id(table_schema)] = table
                    self._tables[key] = table
                    self._table_schemas[key] = table_schema
                domain_version.tables = tuple(
                    self._tables[(dataset_id, version_id, table_schema["id"])]
                    for table_schema in table_schemas
                )
                domain_version.exports = self._make_exports(
                    version_schema.get("exports", []),
                    domain_version,
                    dataset,
                )
            dataset.versions = tuple(versions)

    @staticmethod
    def _schema_date(value: str | None):
        if not value:
            return None
        return datetime.strptime(value, "%Y-%m-%d").astimezone().date()

    def _make_exports(
        self,
        exports: list[dict[str, Any]],
        version: DatasetVersion,
        dataset: Dataset,
    ) -> tuple[Export, ...]:
        result = []
        for export in exports:
            selection = export.get("tables", [])
            table_ids: tuple[str, ...] | Literal["*"] = (
                "*" if selection == "*" else tuple(selection)
            )
            for scope in export["scopes"]:
                for filetype in export["filetypes"]:
                    result.append(
                        Export(
                            export["name"],
                            table_ids,
                            frozenset({self._scope(scope)}),
                            filetype,
                            version,
                            dataset=dataset,
                        )
                    )
        return tuple(
            sorted(
                result,
                key=lambda item: (
                    item.filetype,
                    len(version.tables) if item.table_ids == "*" else len(item.table_ids),
                ),
            )
        )

    def _table_by_id(self, dataset_id: str, version_id: str, table_id: str) -> Table:
        for (candidate_dataset, candidate_version, candidate_table), table in self._tables.items():
            if (candidate_dataset, candidate_version) == (dataset_id, version_id) and (
                to_snake_case(candidate_table) == to_snake_case(table_id)
            ):
                return table
        raise DatasetTableNotFound(
            f"Table {table_id!r} does not exist in dataset {dataset_id!r} version {version_id!r}."
        )

    def _make_table_base(self, dataset: Dataset, schema: dict[str, Any]) -> Table:
        status = schema.get("status")
        zoom = schema.get("zoom")
        return Table(
            schema["id"],
            dataset=dataset,
            version=SemVer(str(schema["version"])),
            title=schema.get("title"),
            description=schema.get("description"),
            shortname_override=schema.get("shortname"),
            crs_override=schema.get("crs"),
            status=TableStatus(status.strip()) if status else TableStatus.stable,
            derived_from=tuple(schema.get("derivedFrom", [])),
            scopes=self._scopes_for(schema.get("auth")),
            max_zoom=zoom["max"] if zoom is not None else 30,
            min_zoom=zoom["min"] if zoom is not None else 15,
            metadata=self._metadata(schema),
            schema_metadata=self._metadata(schema["schema"]),
        )

    def _table_for_schema(self, dataset_id: str, table_id: str) -> Table:
        default_version = self._datasets[dataset_id].default_version
        try:
            return self._table_by_id(dataset_id, default_version, table_id)
        except DatasetTableNotFound as exc:
            raise DatasetTableNotFound(
                f"Table {table_id!r} in dataset {dataset_id!r} "
                f"default version {default_version!r} is not in this repository."
            ) from exc

    def _make_table_contents(self) -> None:
        processed_schemas = set()
        for key, schema in self._table_schemas.items():
            if id(schema) in processed_schemas:
                continue
            processed_schemas.add(id(schema))
            table = self._tables[key]
            schema_data = schema["schema"]
            properties = schema_data.get("properties", {})
            required_fields = set(schema_data.get("required", []))
            table.fields = tuple(
                self._make_field(
                    {**field_schema, "id": field_id},
                    table,
                    required=field_id in required_fields,
                )
                for field_id, field_schema in properties.items()
            )
            identifier = schema_data.get("identifier", ["id"])
            if not isinstance(identifier, list):
                identifier = [identifier]
            if len(identifier) > 1 and "id" not in properties:
                table.fields = (
                    self._make_field(
                        {
                            "id": "id",
                            "type": "string",
                            **({"faker": "joiner"} if schema.get("temporal") else {}),
                        },
                        table,
                        required=True,
                    ),
                    *table.fields,
                )
            table.identifier_fields = tuple(table.get_field_by_id(item) for item in identifier)
            display_field = schema_data.get("display")
            if display_field:
                table.display_field = table.get_field_by_id(display_field)
            temporal = schema.get("temporal")
            if temporal is not None:
                identifier_field = table.get_field_by_id(temporal["identifier"])
                table.temporal = Temporal(
                    identifier_field,
                    {
                        dimension: TemporalDimensionFields(
                            table.get_field_by_id(fields[0]),
                            table.get_field_by_id(fields[1]),
                        )
                        for dimension, fields in temporal["dimensions"].items()
                    },
                )
            if "mainGeometry" in schema_data:
                table.main_geometry_field = table.get_field_by_id(schema_data["mainGeometry"])
                table.main_geometry_explicit = True
            table.related_datasets = tuple(
                self._dataset(dataset_id)
                for dataset_id in sorted(self._related_dataset_ids(schema))
            )
            table.rla = self._make_rla(schema, table)

        geometry_processed = set()
        for key, schema in self._table_schemas.items():
            if id(schema) in geometry_processed:
                continue
            geometry_processed.add(id(schema))
            table = self._tables[key]
            table.subresources = self._make_subresources(schema, table)
            geometry_id = schema["schema"].get("mainGeometry")
            geometry = table.get_field_by_id(geometry_id) if geometry_id else None
            if geometry is not None and self._field_data[id(geometry)].get("relation"):
                related_table = self._table_for_schema(
                    *self._relation_target(
                        self._field_data[id(geometry)]["relation"],
                        table,
                    )
                )
                table.related_main_geometry_field = related_table.main_geometry_field

    @staticmethod
    def _related_dataset_ids(schema: dict[str, Any]) -> set[str]:
        dataset_ids = set()
        properties = schema["schema"].get("properties", {})
        for field in properties.values():
            relation = field.get("relation")
            if relation:
                dataset_ids.add(relation.split(":", 1)[0])

            if field.get("type") == "object":
                subfields = field.get("properties", {}).values()
            elif field.get("type") == "array" and field.get("items", {}).get("type") == "object":
                subfields = field["items"].get("properties", {}).values()
            else:
                subfields = ()
            for subfield in subfields:
                relation = subfield.get("relation")
                if relation:
                    dataset_ids.add(relation.split(":", 1)[0])
        return dataset_ids

    def _make_field(
        self,
        schema: dict[str, Any],
        table: Table,
        parent: Field | None = None,
        *,
        required: bool = False,
    ) -> Field:
        field_type = schema.get("type") or schema.get("$ref")
        if field_type is None:
            raise RuntimeError(f"No 'type' or '$ref' found for field {schema['id']!r}.")
        item_definition = schema.get("items", {}) if field_type == "array" else {}
        faker_data = schema.get("faker")
        if isinstance(faker_data, str):
            faker = Faker(name=faker_data)
        elif isinstance(faker_data, Mapping):
            faker = Faker(
                name=faker_data["name"],
                properties={key: value for key, value in faker_data.items() if key != "name"},
            )
        else:
            faker = None
        unit = schema.get("unit")
        if isinstance(unit, Mapping):
            unit = unit.get("value", unit)
        field = Field(
            schema["id"],
            table=table,
            parent_field=parent,
            type=str(field_type),
            title=schema.get("title"),
            description=schema.get("description"),
            unit=unit,
            shortname_override=schema.get("shortname"),
            required=required,
            format=schema.get("format"),
            multipleof=schema.get("multipleOf"),
            enum=tuple(schema["enum"]) if "enum" in schema else None,
            faker=faker,
            provenance=schema.get("provenance"),
            crs_override=schema.get("crs"),
            item_type=item_definition.get("type"),
            item_definition=item_definition,
            constraints=schema.get("constraints", {}),
            scopes=self._scopes_for(schema.get("auth")),
            filter_scopes=self._scopes_for(schema.get("filterAuth")),
        )
        self._field_data[id(field)] = schema
        field_name = toCamelCase(schema["id"])
        if parent is not None:
            parent_schema = self._field_data[id(parent)]
            if parent_schema.get("type") == "object" and not parent_schema.get("relation"):
                parent_name = toCamelCase(parent_schema["id"])
                field_name = toCamelCase(f"{parent_name}_{schema['id']}")
        self._field_names[id(field)] = field_name
        subfield_properties = {}
        subfield_required = set()
        if field_type == "object":
            subfield_properties = schema.get("properties", {})
            subfield_required = set(schema.get("required", []))
        elif field_type == "array" and item_definition.get("type") == "object":
            subfield_properties = item_definition.get("properties", {})
            subfield_required = set(item_definition.get("required", []))
        field.subfields = tuple(
            self._make_field(
                {**subfield, "id": subfield_id},
                table,
                field,
                required=subfield_id in subfield_required,
            )
            for subfield_id, subfield in subfield_properties.items()
        )
        return field

    def _make_subresources(self, schema: dict[str, Any], table: Table) -> tuple[Subresource, ...]:
        dataset_id = table.dataset.id
        subresources = []
        for relation, field_id in schema.get("subresources", {}).items():
            parts = relation.split(":")
            if len(parts) != 2:
                raise DatasetTableNotFound(
                    f"Invalid subresource reference {relation!r} in {dataset_id}.{schema['id']}."
                )
            related_table = self._table_for_schema(dataset_id, parts[1])
            try:
                related_field = related_table.get_field_by_id(field_id)
            except DatasetFieldNotFound as exc:
                raise DatasetFieldNotFound(
                    f"Subresource field {field_id!r} does not exist in table "
                    f"{related_table.id!r}, declared by {dataset_id}.{table.id}."
                ) from exc
            subresources.append(Subresource(related_table, related_field))
        return tuple(subresources)

    def _make_rla(self, schema: dict[str, Any], table: Table) -> RowLevelAuthorisation | None:
        rla = schema.get("rowLevelAuth")
        if not rla:
            return None
        source = self._find_field(table, toCamelCase(rla["source"].replace(".", "_")))
        targets = tuple(
            self._find_field(table, toCamelCase(field_id.replace(".", "_")))
            for field_id in rla["targets"]
        )
        return RowLevelAuthorisation(
            targets,
            source,
            {
                value.lower() == "true": frozenset(self._scope(scope) for scope in scopes)
                for value, scopes in rla["authMap"].items()
            },
        )

    def _dataset(self, dataset_id: str) -> Dataset:
        try:
            return self._datasets[dataset_id]
        except KeyError:
            raise DatasetNotFound(
                f"Dataset {dataset_id!r} referenced by the authored repository is not available."
            ) from None

    @staticmethod
    def _find_field(table: Table, field_id: str) -> Field:
        candidates = [*table.fields]
        while candidates:
            field = candidates.pop()
            if field.id == field_id:
                return field
            candidates.extend(field.subfields)
        raise DatasetFieldNotFound(f"Field {field_id!r} does not exist in table {table.id!r}.")

    def _make_relations(self) -> None:
        processed_schemas = set()
        for key, schema in self._table_schemas.items():
            if id(schema) in processed_schemas:
                continue
            processed_schemas.add(id(schema))
            table = self._tables[key]
            relations = schema["schema"].get("additionalRelations", {})
            for relation_id, relation_data in relations.items():
                try:
                    related_table = self._table_for_schema(
                        table.dataset.id,
                        relation_data["table"],
                    )
                    related_field = related_table.get_field_by_id(relation_data["field"])
                except (DatasetTableNotFound, DatasetFieldNotFound) as exc:
                    raise DatasetTableNotFound(
                        f"Additional relation {relation_id!r} in table "
                        f"{table.dataset.id}.{table.id} references a missing table or field."
                    ) from exc
                self._additional_relation_data[(id(table), relation_id)] = relation_data
                self._additional_relations[(id(table), relation_id)] = AdditionalRelation(
                    relation_id,
                    table,
                    related_table,
                    related_field,
                    relation_data.get("format", "summary"),
                    related_dataset=related_table.dataset,
                )
            table.additional_relations = tuple(
                self._additional_relations[(id(table), relation_id)] for relation_id in relations
            )

        for key, schema in self._table_schemas.items():
            table = self._tables[key]
            for field in self._all_fields(table):
                field_data = self._field_data[id(field)]
                relation = field_data.get("relation")
                if not relation:
                    continue
                target_dataset_id, target_table_id = self._relation_target(relation, table)
                target = self._table_for_schema(target_dataset_id, target_table_id)
                target_schema = self._table_schemas[
                    (target.dataset.id, target.dataset.default_version, target.id)
                ]
                related_fields = self._related_field_ids(field_data, target, target_schema)
                target_field_nodes = (
                    tuple(target.get_field_by_id(field_id) for field_id in related_fields)
                    if related_fields is not None
                    else None
                )
                reverse = self._reverse_relation(target, table, field)
                field_type = field_data.get("type") or field_data.get("$ref")
                table_identifier = self._identifier_ids(schema)
                identifier_part = field.parent_field is None and (
                    field.id == "id" or field.id in table_identifier
                )
                relation_kind = (
                    RelationKind.MANY_TO_MANY
                    if field_type == "array"
                    else (RelationKind.ONE_TO_ONE if identifier_part else RelationKind.ONE_TO_MANY)
                )
                field.relation = TableRelation(
                    target,
                    relation_kind,
                    target_field_nodes,
                    reverse=reverse,
                    loose=self._is_loose_relation(field_data, target_schema),
                )

    @staticmethod
    def _all_fields(table: Table) -> Iterator[Field]:
        fields = list(table.fields)
        while fields:
            field = fields.pop()
            yield field
            fields.extend(field.subfields)

    def _relation_target(self, relation: str, table: Table) -> tuple[str, str]:
        try:
            dataset_id, table_id = relation.split(":")
        except ValueError as exc:
            raise DatasetTableNotFound(
                f"Invalid relation {relation!r} in table {table.dataset.id}.{table.id}."
            ) from exc
        self._dataset(dataset_id)
        return dataset_id, table_id

    @staticmethod
    def _identifier_ids(schema: dict[str, Any]) -> list[str]:
        identifier = schema["schema"].get("identifier", ["id"])
        return identifier if isinstance(identifier, list) else [identifier]

    @staticmethod
    def _related_field_ids(
        field_data: dict[str, Any],
        target: Table,
        target_schema: dict[str, Any],
    ) -> list[str] | None:
        if not field_data.get("relation"):
            return None
        field_type = field_data.get("type") or field_data.get("$ref")
        if field_type == "object":
            return [
                field_id
                for field_id, field in field_data.get("properties", {}).items()
                if field.get("format") not in {"date", "date-time"}
            ]
        identifiers = _GraphMaterializer._identifier_ids(target_schema)
        if _GraphMaterializer._raw_is_loose(field_data, target_schema):
            return identifiers[:1]
        return identifiers

    def _is_loose_relation(
        self,
        field_data: dict[str, Any],
        target_schema: dict[str, Any],
    ) -> bool:
        return self._raw_is_loose(field_data, target_schema)

    @staticmethod
    def _raw_is_loose(field_data: dict[str, Any], target_schema: dict[str, Any]) -> bool:
        temporal = target_schema.get("temporal")
        if not temporal:
            return False
        field_type = field_data.get("type") or field_data.get("$ref")
        item_schema = field_data.get("items", {}) if field_type == "array" else {}
        if field_type in {"string", "integer"} or (
            field_type == "array" and item_schema.get("type") != "object"
        ):
            return True

        if field_type == "array":
            properties = item_schema.get("properties", {})
        elif field_type == "object":
            properties = field_data.get("properties", {})
        else:
            raise ValueError("Relations should have string/array/object type")

        identifier_ids = _GraphMaterializer._identifier_ids(target_schema)
        temporal_identifier = temporal["identifier"]
        target_properties = target_schema["schema"].get("properties", {})
        target_ids = {identifier_ids[0], temporal_identifier}
        destination = {
            (
                toCamelCase(field_id),
                str(
                    target_properties.get(field_id, {}).get("type")
                    or target_properties.get(field_id, {}).get("$ref")
                ),
            )
            for field_id in target_ids
        }
        source = {
            (
                toCamelCase(field_id),
                str(field_data.get("type") or field_data.get("$ref")),
            )
            for field_id, field_data in properties.items()
            if field_data.get("format") != "date-time"
        }
        return not destination <= source

    def _reverse_relation(
        self,
        target: Table,
        source: Table,
        field: Field,
    ) -> AdditionalRelation | None:
        field_name = self._field_names[id(field)]
        for relation in target.additional_relations:
            relation_data = self._additional_relation_data[(id(target), relation.id)]
            if (
                relation_data.get("table") == source.id
                and relation_data.get("field") == field_name
            ):
                return relation
        return None

    def _make_profiles(self) -> list[Profile]:
        profiles = []
        seen_ids = set()
        for schema in self._profile_data:
            profile_id = schema["id"]
            if profile_id in seen_ids:
                raise DuplicateProfileId(f"Duplicate profile id {profile_id!r} in repository.")
            seen_ids.add(profile_id)
            profile = Profile(
                profile_id,
                schema.get("name"),
                self._scopes_for(schema.get("scopes")),
                metadata=self._metadata(schema),
            )
            profile_name = schema.get("name") or profile_id
            profile_datasets = {}
            for dataset_id, dataset_schema in schema.get("datasets", {}).items():
                try:
                    dataset = self._datasets[dataset_id]
                except KeyError:
                    raise DatasetNotFound(
                        f"Dataset {dataset_id!r} referenced by profile {profile_id!r} "
                        "is not in this repository."
                    ) from None
                profile_dataset = ProfileDataset(
                    dataset,
                    Permission.from_string(
                        dataset_schema.get("permissions"),
                        source=f"profiles[{dataset_id}].dataset",
                    ),
                    profile=profile,
                )
                profile_tables = {}
                for table_id, table_schema in dataset_schema.get("tables", {}).items():
                    table = self._profile_table(dataset_id, table_id)
                    field_permissions = {}
                    for field_id, permission in table_schema.get("fields", {}).items():
                        try:
                            field = table.get_field_by_id(field_id)
                        except DatasetFieldNotFound as exc:
                            raise DatasetFieldNotFound(
                                f"Field {field_id!r} in profile {profile_id!r} "
                                f"does not exist in {dataset_id}:{table_id}."
                            ) from exc
                        source = (
                            f"profiles[{profile_name}].datasets"
                            f".{dataset_id}.tables.{table_id}.fields.{field_id}"
                        )
                        field_permissions[field] = Permission.from_string(
                            permission,
                            source=source,
                        )
                    permissions = table_schema.get("permissions")
                    if permissions:
                        table_permissions = Permission.from_string(
                            permissions,
                            source=(
                                f"profiles[{profile_name}].datasets.{dataset_id}.tables.{table_id}"
                            ),
                        )
                    elif table_schema.get("fields"):
                        table_permissions = Permission(
                            PermissionLevel.SUBOBJECTS_ONLY,
                            source=(
                                f"profiles[{profile_name}].datasets"
                                f".{dataset_id}.tables.{table_id}.fields.*"
                            ),
                        )
                    else:
                        raise RuntimeError(
                            f"Profile table {profile_id}.{dataset_id}.{table_id} is invalid: "
                            "no permissions are given for the table or field."
                        )
                    profile_tables[table_id] = ProfileTable(
                        table,
                        table_permissions,
                        field_permissions,
                        tuple(
                            tuple(items) for items in table_schema.get("mandatoryFilterSets", [])
                        ),
                        dataset=profile_dataset,
                    )
                profile_dataset.tables = profile_tables
                profile_datasets[dataset_id] = profile_dataset
            profile.datasets = profile_datasets
            profiles.append(profile)
        return profiles

    def _profile_table(self, dataset_id: str, table_id: str) -> Table:
        default_version = self._datasets[dataset_id].default_version
        try:
            return self._tables[(dataset_id, default_version, table_id)]
        except KeyError:
            raise DatasetTableNotFound(
                f"Table {table_id!r} referenced by a profile does not exist in "
                f"dataset {dataset_id!r}."
            ) from None
