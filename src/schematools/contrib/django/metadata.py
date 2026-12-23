"""Prepare graph imports completely before executing catalog and table writes."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import requests
from django.conf import settings
from django.core.management import BaseCommand, call_command
from django.db import transaction
from more_ds.network.url import URL

from schematools.contrib.django.management.commands.create_tables import create_tables
from schematools.contrib.django.management.commands.create_views import create_views, plan_views
from schematools.contrib.django.management.commands.migration_helpers import execute_table_changes
from schematools.contrib.django.models import (
    Dataset,
    DatasetField,
    DatasetTable,
    DatasetVersion,
    Profile,
    Publisher,
    Scope,
)
from schematools.db.catalog import project_graph
from schematools.db.layout import Layout, PhysicalTable, plan_layout
from schematools.db.migration_planning import (
    Deployment,
    TableOptions,
    TablePlanner,
)
from schematools.domain.graph import DatabaseGraphRepository, JsonGraphRepository
from schematools.domain.graph.changes import compare_graphs
from schematools.domain.graph.objects import Graph
from schematools.domain.graph.repositories import DatasetSource
from schematools.naming import to_snake_case

logger = logging.getLogger(__name__)


def _check_snapshot_identity(stored: object, record_id: str, kind: str) -> None:
    label = f"{kind} {record_id!r}"
    if stored is None:
        logger.warning("Replacing missing %s snapshot from source.", label)
        return
    if not isinstance(stored, str):
        raise TypeError(f"Expected stored {label} snapshot to be JSON text.")
    try:
        previous = json.loads(stored)
    except json.JSONDecodeError:
        logger.warning("Replacing invalid %s snapshot from source.", label)
        return
    body = previous.get(kind) if isinstance(previous, dict) else None
    if isinstance(body, dict) and "id" in body and body["id"] != record_id:
        raise ValueError(f"Catalog {label} collides with stored identity {body['id']!r}.")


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
            dataset = Dataset(name=self.name, **self.values)
            dataset.save()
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
    display_field = None
    if not nested:
        if table.display_identifier:
            display_field = physical.primary_key.name
        elif table.display_field is not None:
            display_field = physical.field_column(table.display_field).name
    return TableMetadata(
        {
            "name": to_snake_case(physical.id),
            "version": str(table.version),
            "auth": " ".join(sorted(scope.id for scope in scopes)),
            "display_field": display_field,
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
    graph: Graph,
    layout: Layout,
    dataset_id: str,
    source: DatasetSource,
    snapshot: dict[str, Any],
    existing: Dataset | None,
) -> DatasetMetadata:
    """Prepare catalog values from the selected dataset so they match its source snapshot."""
    dataset = graph.get_dataset(dataset_id)
    if existing is not None:
        _check_snapshot_identity(existing.graph_snapshot, dataset_id, "dataset")
    tables = {}
    versions = {}
    for version in dataset.versions:
        physical = layout.version(dataset_id, version.id)
        tables.update(
            (table.name, _table_metadata(table, dataset_id))
            for table in physical.values()
            if table.origin.purpose != "through"
        )
        versions[version.id] = (
            DatasetVersion.Status[version.status.value.upper()],
            tuple(layout.table(dataset_id, version.id, table.id).name for table in version.tables),
        )
    return DatasetMetadata(
        to_snake_case(dataset_id),
        {
            "graph_snapshot": json.dumps(snapshot, sort_keys=True, separators=(",", ":")),
            "view_data": _read_sidecar(source.location),
            "auth": " ".join(sorted(scope.id for scope in dataset.scopes)),
            "path": source.path,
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
    """Choose local or remote sources so both use the same graph import path."""
    schema_directory = options["schema"]
    if not schema_directory:
        schema_url = str(options["schema_url"])
        repository = JsonGraphRepository(schema_url)
        return {
            dataset_id: (repository, dataset_id)
            for dataset_id in repository.materialize().datasets
        }

    root = Path(schema_directory).resolve()
    repository = JsonGraphRepository(root)
    return {dataset_id: (repository, dataset_id) for dataset_id in repository.dataset_sources()}


def import_graph(command: BaseCommand, options: Mapping[str, Any]) -> None:
    """Check every selected change first so conflicts can't leave a partial import."""
    selected = _select_sources(options)
    current = {row.name: row for row in Dataset.objects.all()}
    table_options = TableOptions(
        migrate=bool(options["migrate_tables"]),
        create=bool(options["create_tables"]),
        table_id=options.get("table_id"),
    )
    previous_graph = (
        DatabaseGraphRepository().materialize()
        if selected and current and (table_options.migrate or table_options.create)
        else None
    )
    previous = plan_layout(previous_graph) if previous_graph is not None else None
    graphs = {}
    layouts = {}
    catalogs = {}
    plan = []
    selections = {}
    sidecar_sql = {}
    enabled = {}
    for repository, dataset_id in dict.fromkeys(selected.values()):
        graph = repository.materialize()
        if repository not in layouts:
            graphs[repository] = graph
            layouts[repository] = plan_layout(graph)
            catalogs[repository] = project_graph(graph)
        selections.setdefault(repository, []).append(dataset_id)
        prepared = _prepare_dataset(
            graph,
            layouts[repository],
            dataset_id,
            repository.dataset_sources()[dataset_id],
            catalogs[repository].datasets[dataset_id],
            current.get(to_snake_case(dataset_id)),
        )
        plan.append(prepared)
        sidecar_sql.setdefault(repository, {})[dataset_id] = prepared.values["view_data"]
        enabled.setdefault(repository, {})[dataset_id] = (
            prepared.existing.enable_db if prepared.existing is not None else True
        )
    names = [prepared.name for prepared in plan]
    if len(set(names)) != len(names):
        raise ValueError(f"Conflicting selected dataset identities: {names!r}.")
    planner = TablePlanner(previous, table_options)
    table_plans = [
        planner.plan(
            layouts[repository],
            compare_graphs(previous_graph, graphs[repository], dataset_ids),
            {
                dataset_id: Deployment(
                    enable_db=current[to_snake_case(dataset_id)].enable_db
                    if to_snake_case(dataset_id) in current
                    else True
                )
                for dataset_id in dataset_ids
            },
        )
        for repository, dataset_ids in selections.items()
    ]
    view_plans = []
    if options["create_views"]:
        for repository, dataset_ids in selections.items():
            view_plans.extend(
                plan_views(
                    graphs[repository],
                    layouts[repository],
                    sidecar_sql[repository],
                    dataset_ids,
                    enabled[repository],
                )
            )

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
        for table_plan in table_plans:
            execute_table_changes(command, table_plan)
        if table_options.create:
            create_tables(command, table_plans, allow_unmanaged=True)
        if options["create_views"] and plan:
            create_views(command, view_plans)


def _index_catalog_rows(
    rows: Iterable[dict[str, Any]], kind: str
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    current = {}
    identities = {}
    for row in rows:
        key = row["pk"].replace("/", "_").lower()
        if key in current:
            raise ValueError(f"Duplicate {kind} catalog key {key!r}.")
        current[key] = row
        stored = row["graph_snapshot"]
        if stored is None:
            continue
        try:
            snapshot = json.loads(stored)
        except json.JSONDecodeError:
            logger.debug(
                "Unreadable %s snapshot %r; locating selected records by catalog key.",
                kind,
                row["pk"],
            )
            continue
        body = snapshot.get(kind) if isinstance(snapshot, dict) else None
        if isinstance(body, dict) and isinstance(body.get("id"), str):
            record_id = body["id"]
            if record_id in identities:
                raise ValueError(f"Duplicate {kind} identity {record_id!r} in catalog.")
            identities[record_id] = row
    return current, identities


def import_catalog_metadata(
    command: BaseCommand,
    kind: Literal["publisher", "scope", "profile"],
    files: list[str | Path],
    schema_url: str,
) -> None:
    """Prepare selected auxiliary records against complete source graph context."""
    repositories: dict[Path | str, JsonGraphRepository] = {}
    selections = []
    if files:
        for filename in files:
            path = Path(filename).resolve()
            data = json.loads(path.read_text())
            if not isinstance(data, dict) or data.get("type", kind) != kind:
                raise ValueError(f"Expected a {kind} definition in {path!s}.")
            root = next(
                (parent for parent in path.parents if (parent / "datasets").is_dir()), None
            )
            if root is None:
                raise ValueError(f"No complete schema repository root found for {path!s}.")
            repositories.setdefault(root, JsonGraphRepository(root))
            selections.append((root, data["id"]))
    else:
        command.stdout.write(f"Loading {kind}s from {schema_url}")
        repositories[schema_url] = JsonGraphRepository(schema_url)
    selected = {}
    for root, repository in repositories.items():
        catalog = project_graph(repository.materialize())
        records = {
            "publisher": catalog.publishers,
            "scope": catalog.scopes,
            "profile": catalog.profiles,
        }[kind]
        ids = (
            [record_id for selection, record_id in selections if selection == root]
            if files
            else list(records)
        )
        for record_id in ids:
            if record_id not in records:
                raise ValueError(f"Selected {kind} {record_id!r} is absent from {str(root)!r}.")
            selected[record_id] = records[record_id]

    model = {"publisher": Publisher, "scope": Scope, "profile": Profile}[kind]
    fields = ["pk", "name", "graph_snapshot"]
    if kind == "profile":
        fields.append("scopes")
    current, identities = _index_catalog_rows(model.objects.values(*fields), kind)
    plan = []
    selected_keys = {}
    for record_id, record in selected.items():
        body = record[kind]
        key = record_id.replace("/", "_").lower()
        previous = identities.get(record_id) or current.get(key)
        pk = previous["pk"] if previous else key
        if pk in selected_keys and selected_keys[pk] != record_id:
            raise ValueError(f"Catalog {kind} key {pk!r} collides for {record_id!r}.")
        selected_keys[pk] = record_id
        values = {
            "name": body["name"] if body["name"] is not None else record_id,
            "graph_snapshot": json.dumps(record, sort_keys=True, separators=(",", ":")),
        }
        if kind == "profile":
            values["scopes"] = json.dumps(body["scopes"])
        if previous is not None:
            _check_snapshot_identity(previous["graph_snapshot"], record_id, kind)
        plan.append((pk, values, previous is not None))
    with transaction.atomic():
        for pk, values, exists in plan:
            if exists:
                model.objects.filter(pk=pk).update(**values)
            else:
                model(id=pk, **values).save()
    command.stdout.write(f"Imported {kind}s: {len(plan)}" if plan else f"No new {kind}s imported.")
