"""Explicit, graph-derived catalog format. Source documents are not this contract."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from typing import Any

from schematools.domain.graph.objects import (
    Field,
    FieldItems,
    Graph,
    Permission,
    Scope,
    Table,
)
from schematools.exceptions import (
    DuplicateProfileId,
    DuplicateScopeId,
)
from schematools.naming import to_snake_case


@dataclass
class Catalog:
    datasets: dict[str, dict[str, Any]] = dataclass_field(default_factory=dict)
    publishers: dict[str, dict[str, Any]] = dataclass_field(default_factory=dict)
    scopes: dict[str, dict[str, Any]] = dataclass_field(default_factory=dict)
    profiles: dict[str, dict[str, Any]] = dataclass_field(default_factory=dict)

    def records(self) -> Iterable[tuple[str, str, dict[str, Any]]]:
        for kind, records in (
            ("dataset", self.datasets),
            ("publisher", self.publishers),
            ("scope", self.scopes),
            ("profile", self.profiles),
        ):
            for record_id, record in records.items():
                yield kind, record_id, record

    def add(self, kind: str, record: dict[str, Any]) -> None:
        records = {
            "dataset": self.datasets,
            "publisher": self.publishers,
            "scope": self.scopes,
            "profile": self.profiles,
        }[kind]
        authored_id = record[kind]["id"]
        normalized_id = to_snake_case(authored_id.lower()) if kind == "scope" else authored_id
        if any(
            (to_snake_case(key.lower()) if kind == "scope" else key) == normalized_id
            for key in records
        ):
            error = {"scope": DuplicateScopeId, "profile": DuplicateProfileId}.get(
                kind, ValueError
            )
            raise error(f"Duplicate {kind} id {authored_id!r} in catalog snapshots.")
        records[authored_id] = record


def _envelope(kind: str, data: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {kind: data, **extra}


def _table_key(table: Table) -> tuple[str, str, str]:
    return table.dataset.id, table.id, str(table.version)


def _field_path(field: Field) -> list[str]:
    return [*(_field_path(field.parent_field) if field.parent_field else []), field.id]


def _field_ref(field: Field | None) -> list[Any] | None:
    return [list(_table_key(field.table)), _field_path(field)] if field is not None else None


def _scopes(scopes: Iterable[Scope]) -> list[str]:
    return sorted(scope.id for scope in scopes)


def _items_record(items: FieldItems | None) -> dict[str, Any] | None:
    if items is None:
        return None
    return {
        "type": items.type,
        "title": items.title,
        "description": items.description,
        "format": items.format,
        "unit": items.unit,
        "unit_type": items.unit_type,
        "multipleof": items.multipleof,
        "enum": list(items.enum) if items.enum is not None else None,
        "validation": dict(items.validation),
        "constraints": dict(items.constraints),
        "metadata": dict(items.metadata),
        "items": _items_record(items.items),
    }


def _field_record(field: Field) -> dict[str, Any]:
    relation = field.relation
    reverse = relation.reverse if relation else None
    return {
        "id": field.id,
        "type": field.type,
        "title": field.title,
        "description": field.description,
        "unit": field.unit,
        "unit_type": field.unit_type,
        "shortname": field.shortname_override,
        "required": field.required,
        "format": field.format,
        "multipleof": field.multipleof,
        "enum": list(field.enum) if field.enum is not None else None,
        "faker": (
            {"name": field.faker.name, "properties": dict(field.faker.properties)}
            if field.faker
            else None
        ),
        "provenance": field.provenance,
        "crs": field.crs_override,
        "items": _items_record(field.items),
        "validation": dict(field.validation),
        "constraints": dict(field.constraints),
        "metadata": dict(field.metadata),
        "scopes": _scopes(field.scopes),
        "filter_scopes": _scopes(field.filter_scopes),
        "fields": [_field_record(child) for child in field.subfields],
        "relation": (
            {
                "target": list(_table_key(relation.target)),
                "kind": relation.kind.value,
                "target_fields": (
                    [_field_ref(target) for target in relation.target_fields]
                    if relation.target_fields is not None
                    else None
                ),
                "reverse": (
                    [list(_table_key(reverse.parent_table)), reverse.id] if reverse else None
                ),
                "loose": relation.loose,
            }
            if relation
            else None
        ),
    }


def _table_record(table: Table) -> dict[str, Any]:
    temporal = table.temporal
    rla = table.rla
    return {
        "id": table.id,
        "version": str(table.version),
        "title": table.title,
        "description": table.description,
        "shortname": table.shortname_override,
        "crs": table.crs_override,
        "status": table.status.value,
        "derived_from": list(table.derived_from),
        "scopes": _scopes(table.scopes),
        "fields": [_field_record(field) for field in table.fields],
        "identifiers": [_field_ref(field) for field in table.identifier_fields],
        "display": _field_ref(table.display_field),
        "display_identifier": table.display_identifier,
        "temporal": (
            {
                "identifier": _field_ref(temporal.identifier_field),
                "dimensions": [
                    [name, _field_ref(fields.start), _field_ref(fields.end)]
                    for name, fields in temporal.dimensions.items()
                ],
            }
            if temporal
            else None
        ),
        "main_geometry": _field_ref(table.main_geometry_field),
        "related_main_geometry": _field_ref(table.related_main_geometry_field),
        "main_geometry_explicit": table.main_geometry_explicit,
        "related_datasets": sorted(dataset.id for dataset in table.related_datasets),
        "subresources": [
            [list(_table_key(item.table)), _field_ref(item.field)] for item in table.subresources
        ],
        "additional_relations": [
            {
                "id": relation.id,
                "target": list(_table_key(relation.related_table)),
                "field": _field_ref(relation.related_field),
                "format": relation.format,
            }
            for relation in table.additional_relations
        ],
        "rla": (
            {
                "targets": [_field_ref(field) for field in rla.targets],
                "source": _field_ref(rla.source),
                "auth_map": [
                    [value, _scopes(scopes)] for value, scopes in sorted(rla.auth_map.items())
                ],
            }
            if rla
            else None
        ),
        "max_zoom": table.max_zoom,
        "min_zoom": table.min_zoom,
        "metadata": dict(table.metadata),
        "schema_metadata": dict(table.schema_metadata),
    }


def _permission_record(permission: Permission) -> dict[str, Any]:
    return {
        "level": permission.level.name,
        "sub_value": permission.sub_value,
        "source": permission.source,
    }


def project_graph(graph: Graph) -> Catalog:
    """Project supported schema meaning, retaining order only where it is meaningful."""
    catalog = Catalog()
    for publisher in graph.publishers.values():
        catalog.publishers[publisher.id] = _envelope(
            "publisher",
            {"id": publisher.id, "name": publisher.name, "metadata": dict(publisher.metadata)},
        )
    for scope in graph.scopes.values():
        catalog.scopes[scope.id] = _envelope(
            "scope",
            {
                "id": scope.id,
                "name": scope.name,
                "owner": scope.owner.id if scope.owner else None,
                "production_package": scope.production_package,
                "non_production_package": scope.non_production_package,
                "metadata": dict(scope.metadata),
            },
        )
    for dataset in graph.datasets.values():
        definitions = {}
        versions = []
        for version in dataset.versions:
            members = []
            for table in version.tables:
                key = _table_key(table)
                definitions[key] = _table_record(table)
                members.append([table.id, str(table.version)])
            versions.append(
                {
                    "id": version.id,
                    "semantic_version": (
                        str(version.semantic_version) if version.semantic_version else None
                    ),
                    "status": version.status.value,
                    "is_default": version.is_default,
                    "enable_api": version.enable_api,
                    "enable_geosearch": version.enable_geosearch,
                    "end_support_date": (
                        version.end_support_date.isoformat() if version.end_support_date else None
                    ),
                    "release_date": version.release_date.isoformat()
                    if version.release_date
                    else None,
                    "metadata": dict(version.metadata),
                    "tables": members,
                    "exports": [
                        {
                            "name": export.name,
                            "tables": ("*" if export.table_ids == "*" else list(export.table_ids)),
                            "scopes": _scopes(export.scopes),
                            "filetype": export.filetype,
                        }
                        for export in version.exports
                    ],
                }
            )
        contact = dataset.contact_point
        catalog.datasets[dataset.id] = _envelope(
            "dataset",
            {
                "id": dataset.id,
                "default_version": dataset.default_version_id,
                "scopes": _scopes(dataset.scopes),
                "publisher": dataset.publisher.id if dataset.publisher else None,
                "owner": dataset.owner,
                "creator": dataset.creator,
                "authorization_grantor": dataset.authorization_grantor,
                "date_created": dataset.date_created.isoformat() if dataset.date_created else None,
                "theme": list(dataset.theme),
                "keywords": list(dataset.keywords),
                "contact_point": {"name": contact.name, "email": contact.email}
                if contact
                else None,
                "title": dataset.title,
                "description": dataset.description,
                "license": dataset.license,
                "crs": dataset.crs,
                "metadata": dict(dataset.metadata),
                "versions": versions,
            },
            tables=list(definitions.values()),
        )
    for profile in graph.profiles.values():
        catalog.profiles[profile.id] = _envelope(
            "profile",
            {
                "id": profile.id,
                "name": profile.name,
                "scopes": _scopes(profile.scopes),
                "metadata": dict(profile.metadata),
                "datasets": [
                    {
                        "target": dataset.target.id,
                        "permissions": _permission_record(dataset.permissions),
                        "tables": [
                            {
                                "target": list(_table_key(table.target)),
                                "permissions": _permission_record(table.permissions),
                                "fields": [
                                    [_field_ref(field), _permission_record(permission)]
                                    for field, permission in sorted(
                                        table.field_permissions.items(),
                                        key=lambda pair: _field_path(pair[0]),
                                    )
                                ],
                                "mandatory_filtersets": [
                                    list(items) for items in table.mandatory_filtersets
                                ],
                            }
                            for _, table in sorted(dataset.tables.items())
                        ],
                    }
                    for _, dataset in sorted(profile.datasets.items())
                ],
            },
        )
    return deepcopy(catalog)
