"""Prepare catalog projections before executing metadata-only imports."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests
from django.conf import settings
from django.core.management import BaseCommand, call_command
from django.db import transaction
from more_ds.network.url import URL

from schematools.contrib.django.models import Dataset, DatasetField, DatasetTable, DatasetVersion
from schematools.db.layout import Layout, PhysicalTable, plan_layout
from schematools.domain.graph import DatabaseGraphRepository, JsonGraphRepository
from schematools.domain.graph.objects import Graph
from schematools.domain.graph.repositories import JsonRepositoryDocuments
from schematools.loaders import FileSystemSchemaLoader
from schematools.naming import to_snake_case


@dataclass
class TableMetadata:
    values: dict[str, Any]
    fields: dict[str, str]


@dataclass
class DatasetMetadata:
    name: str
    values: dict[str, Any]
    tables: dict[str, TableMetadata]
    versions: dict[str, tuple[str, tuple[str, ...]]]
    existing: Dataset | None

    def persist(self) -> None:
        if self.existing is None:
            dataset = Dataset.objects.bulk_create([Dataset(name=self.name, **self.values)])[0]
        else:
            dataset = self.existing
            Dataset.objects.filter(pk=dataset.pk).update(**self.values)

        DatasetTable.objects.filter(dataset=dataset).exclude(db_table__in=self.tables).delete()
        tables = {}
        for name, metadata in self.tables.items():
            table, _ = DatasetTable.objects.update_or_create(
                dataset=dataset, db_table=name, defaults=metadata.values
            )
            tables[name] = table
            DatasetField.objects.filter(table=table).exclude(name__in=metadata.fields).delete()
            for field_name, auth in metadata.fields.items():
                DatasetField.objects.update_or_create(
                    table=table, name=field_name, defaults={"auth": auth}
                )
        for version_id, (status, members) in self.versions.items():
            version, _ = DatasetVersion.objects.update_or_create(
                dataset=dataset, version=version_id, defaults={"status": status}
            )
            version.tables.set([tables[name] for name in members])


def _legacy_dataset(
    documents: JsonRepositoryDocuments, graph: Graph, dataset_id: str
) -> dict[str, Any]:
    data = deepcopy(documents.datasets[dataset_id])
    scopes = {scope["id"]: scope for _, scope in documents.scopes}
    aliases = {ref.lstrip("/").removesuffix(".json"): scope for ref, scope in documents.scopes}

    def inline_auth(value):
        if isinstance(value, dict) and "$ref" in value:
            return deepcopy(aliases[value["$ref"].lstrip("/").removesuffix(".json")])
        if isinstance(value, list):
            return [inline_auth(item) for item in value]
        return value

    def inline_fields(element):
        if "auth" in element:
            element["auth"] = inline_auth(element["auth"])
        if element.get("type") == "object":
            for field in element.get("properties", {}).values():
                inline_fields(field)

    for version_id, version in data["versions"].items():
        version["tables"] = deepcopy(documents.version_tables[(dataset_id, version_id)])
        for table in version["tables"]:
            inline_fields(table)
            inline_fields(table["schema"])
    dataset = graph.get_dataset(dataset_id)
    if dataset.publisher is not None and (
        not isinstance(data.get("publisher"), str) or data["publisher"] == dataset.publisher.name
    ):
        data["publisher"] = deepcopy(
            next(p for p in documents.publishers if p["id"] == dataset.publisher.id)
        )
    data["auth"] = [deepcopy(scopes[scope.id]) for scope in dataset.scopes]
    return data


def _table_metadata(physical: PhysicalTable, dataset_id: str) -> TableMetadata:
    table = physical.origin.table
    nested = physical.origin.purpose == "nested"
    source = physical.origin.field
    scopes = table.scopes
    if nested and source is not None:
        scopes = frozenset(s for s in source.scopes if s.id != "OPENBAAR") or scopes
    authored_fields = source.subfields if nested and source is not None else table.fields
    geometry = None if nested else table.main_geometry_field
    if geometry is None:
        geometry = next((field for field in authored_fields if field.id == "geometry"), None)
    if geometry is None:
        geometry = next((field for field in authored_fields if field.is_geo), None)
    match = re.search(r"schema/(?P<schema>\w+)\.json", geometry.type) if geometry else None
    fields = {"id": "OPENBAAR", "schema": "OPENBAAR", "parent": "OPENBAAR"} if nested else {}
    for field in authored_fields:
        fields[to_snake_case(field.id)] = " ".join(sorted(scope.id for scope in field.scopes))
    return TableMetadata(
        {
            "name": to_snake_case(physical.id),
            "version": str(table.version),
            "auth": " ".join(sorted(scope.id for scope in scopes)),
            "display_field": (
                physical.field_column(table.display_field).name
                if not nested and table.display_field is not None
                else None
            ),
            "geometry_field": physical.field_column(geometry).name if geometry else None,
            "geometry_field_type": match.group("schema") if match else None,
            "is_temporal": not nested and table.is_temporal,
            "enable_geosearch": (
                dataset_id not in settings.AMSTERDAM_SCHEMA["geosearch_disabled_datasets"]
            ),
            # This catalog field is a Python identifier, not a physical column name.
            "id_field": (
                to_snake_case(table.identifier_fields[0].id)
                if not nested and len(table.identifier_fields) == 1
                else "id"
            ),
        },
        fields,
    )


def _prepare_dataset(
    documents: JsonRepositoryDocuments,
    graph: Graph,
    layout: Layout,
    dataset_id: str,
    path: str,
    existing: Dataset | None,
) -> DatasetMetadata | None:
    dataset = graph.get_dataset(dataset_id)
    encoded = json.dumps(_legacy_dataset(documents, graph, dataset_id))
    if existing is not None and existing.schema_data == encoded and existing.path == path:
        return None
    tables = {}
    versions = {}
    for version in dataset.versions:
        physical = layout.version(dataset_id, version.id)
        tables.update(
            (table.name, _table_metadata(table, dataset_id)) for table in physical.values()
        )
        versions[version.id] = (
            DatasetVersion.Status[version.status.value.upper()],
            tuple(layout.table(dataset_id, version.id, table.id).name for table in version.tables),
        )
    return DatasetMetadata(
        to_snake_case(dataset_id),
        {
            "schema_data": encoded,
            "graph_snapshot": json.dumps(documents.dataset_snapshot(dataset_id)),
            "view_data": _read_sidecar(documents.dataset_locations[dataset_id]),
            "auth": " ".join(sorted(scope.id for scope in dataset.scopes)),
            "path": str(path),
            "default_version": dataset.default_version,
            "enable_api": any(version.enable_api for version in dataset.versions),
        },
        tables,
        versions,
        existing,
    )


def _read_sidecar(location: Path | URL) -> str | None:
    if isinstance(location, Path):
        try:
            return location.with_suffix(".sql").read_text()
        except FileNotFoundError:
            return None
    response = requests.get(f"{location}.sql", timeout=60)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.text


def _select_sources(options: Mapping[str, Any]) -> dict[str, tuple[JsonGraphRepository, str]]:
    schema_files = options["schema"]
    if not schema_files:
        schema_url = str(options["schema_url"])
        if urlparse(schema_url).scheme in {"http", "https"}:
            repository = JsonGraphRepository(schema_url)
            return {
                dataset_id: (repository, dataset_id)
                for dataset_id in repository.materialize().datasets
            }
        directory = Path(schema_url).resolve()
        directory.stat()
        if not directory.is_dir():
            raise ValueError(f"Expected a schema directory, got {directory!s}.")
        schema_files = [directory]

    sources: dict[Path, list[Path]] = {}
    selections = []
    for filename in schema_files:
        file = Path(filename).resolve()
        root = FileSystemSchemaLoader.get_root(file)
        sources.setdefault(root, [])
        if not file.is_dir():
            sources[root].append(file)
        selections.append((root, file))
    repositories = {
        root: JsonGraphRepository(root, dataset_files=files) for root, files in sources.items()
    }
    selected = {}
    for root, file in selections:
        repository = repositories[root]
        documents = repository.documents()
        for dataset_id, location in documents.dataset_locations.items():
            if not isinstance(location, Path):
                raise TypeError("Expected filesystem dataset locations.")
            if (file.is_dir() and location.is_relative_to(file)) or location == file:
                key = dataset_id if file.is_dir() else documents.dataset_paths[dataset_id]
                selected[key] = (repository, dataset_id)
    return selected


def import_metadata(command: BaseCommand, options: Mapping[str, Any]) -> None:
    selected = _select_sources(options)
    baseline = DatabaseGraphRepository().materialize()
    current = {row.name: row for row in Dataset.objects.all()}
    # Catalog names are operational identifiers; the baseline uses authored IDs.
    current = {
        to_snake_case(dataset_id): current[to_snake_case(dataset_id)]
        for dataset_id in baseline.datasets
    }
    layouts = {}
    plan = []
    for repository, dataset_id in selected.values():
        graph = repository.materialize()
        if repository not in layouts:
            layouts[repository] = plan_layout(graph)
        documents = repository.documents()
        prepared = _prepare_dataset(
            documents,
            graph,
            layouts[repository],
            dataset_id,
            documents.dataset_paths[dataset_id],
            current.get(to_snake_case(dataset_id)),
        )
        if prepared is not None:
            plan.append(prepared)

    with transaction.atomic():
        if selected and current:
            selected_names = {to_snake_case(dataset_id) for _, dataset_id in selected.values()}
            for name, dataset in current.items():
                if name not in selected_names:
                    command.stdout.write(f"Missing dataset: {name}")
                    call_command("soft_delete_schemas", name)
                elif dataset.delete_date is not None:
                    Dataset.objects.filter(pk=dataset.pk).update(delete_date=None)
                    command.stdout.write(
                        f"* Setting delete date for recreated dataset {name} back to NULL"
                    )
        for prepared in plan:
            prepared.persist()
            command.stdout.write(
                f"  {'Updated' if prepared.existing else 'Created'} {prepared.name}"
            )
        if not plan:
            command.stdout.write("No new datasets imported")
