"""Compatibility input adapter for callers not yet migrated to graph repositories.

Only this adapter navigates legacy wrappers. Layout planning and framework
translation receive finished graph objects. Remove this handoff with the final
legacy caller migration.
"""

from __future__ import annotations

from dataclasses import dataclass

from schematools.domain.graph.objects import (
    AdditionalRelation,
    Dataset,
    DatasetVersion,
    Field,
    FieldItems,
    Graph,
    RelationKind,
    Scope,
    Table,
    TableRelation,
    Temporal,
    TemporalDimensionFields,
)
from schematools.types import DatasetFieldSchema, DatasetSchema, DatasetTableSchema, Faker


@dataclass
class ProjectionInputs:
    graph: Graph
    fields: dict[Field, DatasetFieldSchema]
    tables: dict[Table, DatasetTableSchema]
    stringify_fields: frozenset[Field] = frozenset()


def legacy_projection_inputs(schema: DatasetSchema) -> ProjectionInputs:
    """Resolve the legacy caller's collection before crossing the planning seam."""
    datasets: dict[str, Dataset] = {}
    tables: dict[Table, DatasetTableSchema] = {}
    fields: dict[Field, DatasetFieldSchema] = {}
    table_nodes: dict[int, Table] = {}
    field_nodes: dict[int, Field] = {}
    scopes: dict[str, Scope] = {}

    def scope_set(values):
        return frozenset(scopes.setdefault(value, Scope(value)) for value in values)

    def make_field(raw: DatasetFieldSchema, table: Table, parent: Field | None = None) -> Field:
        faker_data = raw.get("faker")
        faker = (
            Faker(name=faker_data)
            if isinstance(faker_data, str)
            else Faker(
                name=faker_data["name"],
                properties={key: value for key, value in faker_data.items() if key != "name"},
            )
            if faker_data is not None
            else None
        )
        node = Field(
            raw.id,
            table=table,
            parent_field=parent,
            type=raw.type,
            title=raw.title,
            description=raw.description,
            shortname_override=raw.get("shortname"),
            required=raw.required,
            format=raw.format,
            multipleof=raw.multipleof,
            enum=tuple(raw["enum"]) if "enum" in raw else None,
            faker=faker,
            provenance=raw.provenance,
            crs_override=raw.crs,
            items=FieldItems(
                type=raw.get("items", {}).get("type"),
                format=raw.get("items", {}).get("format"),
            )
            if raw.get("items") is not None
            else None,
            constraints={key: raw[key] for key in ("minimum", "maximum") if key in raw},
            scopes=scope_set(raw.auth),
        )
        fields[node] = raw
        field_nodes[id(raw)] = node
        node.subfields = tuple(make_field(child, table, node) for child in raw.subfields)
        return node

    pending = [schema]
    raw_datasets = {}
    while pending:
        raw_dataset = pending.pop()
        if raw_dataset.id in raw_datasets:
            continue
        raw_datasets[raw_dataset.id] = raw_dataset
        dataset = Dataset(
            raw_dataset.id,
            default_version_id=raw_dataset.default_version,
            crs=raw_dataset.get("crs"),
            scopes=scope_set(raw_dataset.auth),
        )
        datasets[dataset.id] = dataset
        versions = []
        for version_id, raw_version in raw_dataset.versions.items():
            version_tables = []
            for raw in raw_version.tables:
                node = table_nodes.get(id(raw))
                if node is None:
                    node = Table(
                        raw.id,
                        dataset=dataset,
                        version=raw.version,
                        shortname_override=raw.get("shortname"),
                        title=raw.title,
                        description=raw.description,
                        crs_override=raw.get("crs"),
                        scopes=scope_set(raw.auth),
                    )
                    table_nodes[id(raw)] = node
                    tables[node] = raw
                    # The legacy helper exposes synthetic storage fields; do not copy them.
                    node.fields = tuple(
                        make_field(value, node)
                        for value in raw.fields
                        if value.id in raw["schema"]["properties"]
                    )
                    node.identifier_fields = tuple(
                        node.get_field_by_id(name) for name in raw.identifier
                    )
                version_tables.append(node)
                for raw_field in [value for value in fields.values() if value.table is raw]:
                    if raw_field.related_table is not None:
                        pending.append(raw_field.related_table.dataset)
            versions.append(
                DatasetVersion(
                    version_id,
                    tuple(version_tables),
                    dataset=dataset,
                    is_default=version_id == dataset.default_version,
                )
            )
        dataset.versions = tuple(versions)

    for node, raw in fields.items():
        target = raw.related_table
        if target is not None:
            target_node = table_nodes[id(target)]
            related = raw.related_fields or ()
            reverse = raw.reverse_relation
            reverse_node = (
                AdditionalRelation(
                    reverse.id,
                    target_node,
                    node.table,
                    node,
                    format=reverse.format,
                    related_dataset=node.table.dataset,
                )
                if reverse is not None
                else None
            )
            if reverse_node is not None:
                target_node.additional_relations = (
                    *target_node.additional_relations,
                    reverse_node,
                )
            node.relation = TableRelation(
                target_node,
                RelationKind.MANY_TO_MANY if raw.nm_relation else RelationKind.ONE_TO_MANY,
                tuple(target_node.get_field_by_id(value.id) for value in related),
                reverse=reverse_node,
                loose=bool(raw.is_loose_relation),
            )
    for node, raw in tables.items():
        if raw.temporal is not None:
            node.temporal = Temporal(
                node.get_field_by_id(raw.temporal.identifier),
                {
                    name: TemporalDimensionFields(
                        node.get_field_by_id(value.start.id), node.get_field_by_id(value.end.id)
                    )
                    for name, value in raw.temporal.dimensions.items()
                },
            )
        if raw.display_field is not None:
            if raw.display_field.id == "id" and not any(value.id == "id" for value in node.fields):
                node.display_identifier = True
            else:
                node.display_field = node.get_field_by_id(raw.display_field.id)
        node.main_geometry_field = next(
            (value for value in node.fields if value.id == raw.main_geometry), None
        )
        node.main_geometry_explicit = raw.has_main_geometry
        if (
            node.main_geometry_field is not None
            and node.main_geometry_field.related_table is not None
        ):
            target = raw.main_geometry_field.related_table
            if target is None:
                raise ValueError(f"Main geometry relation {raw.id!r} has no target.")
            related = target.main_geometry_field
            node.related_main_geometry_field = field_nodes[id(related)]
    return ProjectionInputs(
        Graph(datasets.values(), scopes=scopes.values()),
        fields,
        tables,
        frozenset(
            node for node, raw in fields.items() if "*stringify*" in raw.get("$comment", "")
        ),
    )
