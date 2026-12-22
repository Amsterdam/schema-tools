"""Pure PostgreSQL layout derived from Graph objects, with record-mapping metadata.

The planner consumes resolved Graph objects, not schema-definition documents. Row
columns retain Graph field paths and encodings so adapters can map record values
to physical columns and generated nested or through rows. Adapters execute those
mappings; the planner does not validate or persist record data.
Authored and generated tables retain canonical graph origins and version bindings.
Framework declarations and source-specific normalization stay in their adapters.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field

from schematools import MAX_TABLE_NAME_LENGTH, SRID_3D, TABLE_INDEX_POSTFIX
from schematools.domain.graph.objects import Dataset, Field, Graph, Table
from schematools.naming import to_snake_case


@dataclass(frozen=True)
class Deployment:
    database_schema: str = "public"
    with_dataset_prefix: bool = True
    table_names: Mapping[tuple[str, str, str], str] = dataclass_field(default_factory=dict)
    schema_names: Mapping[tuple[str, str, str], str] = dataclass_field(default_factory=dict)


@dataclass(frozen=True)
class Origin:
    table: Table
    field: Field | None = None
    path: tuple[str, ...] = ()
    purpose: str = "authored"


@dataclass(frozen=True)
class StorageType:
    kind: str
    srid: int | None = None
    dimension: int = 2


@dataclass(frozen=True)
class Relationship:
    column: str
    target: Table
    target_fields: tuple[Field, ...]
    loose: bool = False
    side: str | None = None


@dataclass(frozen=True)
class Constraint:
    name: str
    column: str
    binding: tuple[str, str, str]


@dataclass(frozen=True)
class Index:
    name: str | None
    columns: tuple[str, ...]
    method: str = "btree"
    operators: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    origin: Origin
    required: bool = False
    primary: bool = False
    origins: tuple[Origin, ...] = ()
    relationship: Relationship | None = None
    paths: tuple[tuple[str, ...], ...] = ()
    encoding: str = "value"

    @property
    def field(self) -> Field | None:
        """Return the authored field behind this column, if one exists."""
        return self.origin.field

    @property
    def autoincrement(self) -> bool:
        return self.primary and self.type.endswith("/autoincrement")

    @property
    def array_item_type(self) -> str:
        source = self.field
        items = source.items if source is not None else None
        item_type = (items.format or items.type) if items is not None else None
        return item_type or "string"

    def storage_type(self, *, use_fk_fields: bool = True) -> StorageType:
        relation = self.relationship
        if relation is not None:
            if use_fk_fields:
                if relation.target.has_composite_key and not relation.loose:
                    return StorageType("string")
                key = relation.target_fields[0]
                return _column(key, (key.id,)).storage_type(use_fk_fields=False)
            if self.type == "object":
                key = relation.target.identifier_fields[0]
                return _column(key, (key.id,)).storage_type(use_fk_fields=False)
        source = self.field
        if source is not None and self.origin.purpose not in {
            "row-key",
            "parent",
            "through-source",
            "through-target",
        }:
            if source.is_geo:
                return StorageType(source.type, source.srid, 3 if source.srid in SRID_3D else 2)
            if source.format is not None:
                return StorageType(source.format)
        if self.type.endswith("/definitions/id"):
            return StorageType("/definitions/id")
        return StorageType(self.type)


@dataclass(frozen=True)
class PhysicalTable:
    id: str
    schema: str
    name: str
    origin: Origin
    columns: tuple[Column, ...]
    origins: tuple[Origin, ...] = ()
    relationships: tuple[Relationship, ...] = ()
    constraints: tuple[Constraint, ...] = ()
    indexes: tuple[Index, ...] = ()

    @property
    def primary_key(self) -> Column:
        """Return the table's primary-key column."""
        return next(column for column in self.columns if column.primary)

    def field_column(self, field: Field) -> Column:
        """Resolve an authored field to its column across all version origins."""
        for column in self.columns:
            if column.origin.field is field or any(
                origin.field is field for origin in column.origins
            ):
                return column
        raise LookupError(f"Unmapped field {field.id!r} in {self.schema}.{self.name}.")

    def column(self, name: str) -> Column:
        """Resolve a physical column name or raise LookupError if it is unknown."""
        for column in self.columns:
            if column.name == name:
                return column
        raise LookupError(f"Unknown column {name!r} in {self.schema}.{self.name}.")

    def source_column(self, path: tuple[str, ...]) -> Column:
        """Resolve a Graph field or generated projection path to its physical column."""
        for column in self.columns:
            origin = column.origin
            if origin.path == path:
                return column
            if path == ("id",) and origin.purpose in {"row-key", "composite-key"}:
                return column
            if path == ("parent",) and origin.purpose == "parent":
                return column
            if (
                self.origin.purpose == "through"
                and origin.purpose == "relation-attribute"
                and origin.field is not None
                and path == (origin.field.id,)
            ):
                return column
        raise LookupError(
            f"Unmapped projection field {'.'.join(path)!r} in {self.schema}.{self.name}."
        )

@dataclass(frozen=True)
class Layout:
    bindings: Mapping[tuple[str, str, str], PhysicalTable]
    origins: Mapping[tuple[str, str, str], Origin]
    datasets: Mapping[str, Dataset] = dataclass_field(default_factory=dict)

    @property
    def tables(self) -> tuple[PhysicalTable, ...]:
        """Return the distinct physical table objects shared by the layout's bindings."""
        return tuple({id(table): table for table in self.bindings.values()}.values())

    def table(self, dataset: str, version: str, projection: str) -> PhysicalTable:
        """Resolve a dataset-version projection to its physical table or raise LookupError."""
        try:
            return self.bindings[(dataset, version, projection)]
        except KeyError:
            raise LookupError(
                f"Unknown projection {projection!r} in {dataset!r} version {version!r}."
            ) from None

    def origin(self, dataset: str, version: str, projection: str) -> Origin:
        """Return the canonical authored origin for a dataset-version projection."""
        self.table(dataset, version, projection)
        return self.origins[(dataset, version, projection)]

    def representative(self, table: PhysicalTable) -> tuple[str, str, str]:
        """Choose one latest-version entry so a shared table is handled only once."""
        return max(
            (key for key, physical in self.bindings.items() if physical is table),
            key=lambda key: self.origin(*key).table.version,
        )

    def dataset(self, dataset: str) -> Dataset:
        """Find the dataset through its tables so callers needn't store duplicate references."""
        if dataset in self.datasets:
            return self.datasets[dataset]
        for (dataset_id, _, _), origin in self.origins.items():
            if dataset_id == dataset:
                return origin.table.dataset
        raise LookupError(f"Dataset {dataset!r} is absent from the layout.")

    def version(self, dataset: str, version: str) -> dict[str, PhysicalTable]:
        """Return physical tables keyed by projection ID for the requested dataset version."""
        return {
            projection: table
            for (dataset_id, version_id, projection), table in self.bindings.items()
            if (dataset_id, version_id) == (dataset, version)
        }

def _column(
    field: Field, path: tuple[str, ...], prefix: str = "", *, child: bool = False
) -> Column:
    """Describe a field's physical column name, type, key status and authored origin."""
    primary = (
        not child
        and not field.is_subfield
        and (field.id == "id" or field.table.identifier_fields == (field,))
    )
    name = field.shortname
    if field.relation is not None and field.nm_relation is None and not primary:
        name += "_id"
    name = to_snake_case(f"{prefix}_{name}" if prefix else name)
    paths = (path,)
    encoding = "value"
    if field.is_object and field.relation is not None:
        paths = tuple(
            (*path, subfield.id)
            for subfield in field.subfields
            if not subfield.is_temporal_range and subfield.id not in field.relation_attributes
        )
        encoding = "join"
    return Column(
        name,
        field.type,
        Origin(field.table, field, path),
        field.required,
        primary,
        paths=paths,
        encoding=encoding,
    )


def _stored_columns(fields: tuple[Field, ...], *, child: bool = False) -> tuple[Column, ...]:
    """Describe stored fields, expanding nested objects and composite relations."""
    result = []
    for field in fields:
        if (
            field.type.endswith("definitions/schema")
            or field.nm_relation
            or field.is_array_of_objects
        ):
            continue
        if not field.is_nested_object or field.format == "json":
            result.append(_column(field, (field.id,), child=child))
        if (field.is_nested_object and field.format != "json") or field.is_composite_key:
            result.extend(
                _column(subfield, (field.id, subfield.id), field.shortname, child=child)
                for subfield in field.subfields
                if not subfield.is_temporal_range
            )
    return tuple(result)


def _columns(table: Table) -> tuple[Column, ...]:
    """Describe stored columns, including flattened fields and any synthetic composite key."""
    result = []
    if table.has_composite_key and not any(field.id == "id" for field in table.fields):
        result.append(
            Column(
                "id",
                "string",
                Origin(table, purpose="composite-key"),
                True,
                True,
                paths=tuple((field.id,) for field in table.identifier_fields),
                encoding="join",
            )
        )
    result.extend(_stored_columns(table.fields))
    return tuple(result)


def _relationships(columns: tuple[Column, ...]) -> tuple[Relationship, ...]:
    """Keep relation targets with the columns so later steps needn't reload schema files."""
    return tuple(
        Relationship(
            column.name,
            source.relation.target,
            source.related_fields or (),
            source.is_loose_relation,
        )
        for column in columns
        if (source := column.field) is not None
        and source.relation is not None
        and source.nm_relation is None
    )


def _generated(
    table: Table,
) -> list[tuple[str, str, Origin, tuple[Column, ...], tuple[Relationship, ...]]]:
    """Describe nested and through tables so each stays linked to its source field."""
    result = []
    for source in table.fields:
        target = source.related_table
        nested = source.is_array_of_objects and target is None
        through = target is not None and (
            source.nm_relation is not None
            or (
                not source.is_loose_relation
                and (source.is_composite_key or target.is_temporal or source.relation_attributes)
            )
        )
        if not nested and not through:
            continue
        columns = [
            Column(
                "id",
                "integer/autoincrement",
                Origin(table, source, (source.id,), "row-key"),
                True,
                True,
            )
        ]
        relationships = []
        if nested:
            parent_type = "string" if table.has_composite_key else table.identifier_fields[0].type
            columns.append(
                Column(
                    "parent_id",
                    parent_type,
                    Origin(table, source, (), "parent"),
                    paths=(("parent",),),
                )
            )
            relationships.append(
                Relationship("parent_id", table, table.identifier_fields, side="parent")
            )
            columns.extend(_stored_columns(source.subfields, child=True))
            relationships.extend(_relationships(tuple(columns[2:])))
        else:
            if target is None:
                raise ValueError(f"Through projection {table.id}.{source.id} has no target.")
            for side, id_, shortname, related, subfields in (
                ("source", table.id, table.shortname, table, table.identifier_fields),
                ("target", source.id, source.shortname, target, source.subfields),
            ):
                name = to_snake_case(f"{shortname}_id")
                composite = related.has_composite_key and (
                    side == "source" or not source.is_loose_relation
                )
                keys = related.identifier_fields if side == "source" else source.related_fields
                embedded = side == "source" or source.is_object or source.is_array_of_objects
                paths = (
                    tuple((id_, key.id) for key in keys or ())
                    if embedded
                    else ((id_,),)
                )
                if side == "source" and not composite:
                    paths = ((id_, table.identifier_fields[0].id),)
                columns.append(
                    Column(
                        name,
                        "object" if composite else "string",
                        Origin(table, source, (id_,), f"through-{side}"),
                        paths=paths,
                        encoding=(
                            "join"
                            if composite or (side == "target" and embedded)
                            else "value"
                        ),
                    )
                )
                relationships.append(
                    Relationship(
                        name,
                        related,
                        keys or (),
                        source.is_loose_relation if side == "target" else False,
                        side,
                    )
                )
                if composite:
                    columns.extend(
                        Column(
                            to_snake_case(
                                f"{shortname}_{child.shortname if side == 'target' else child.id}"
                            ),
                            child.type,
                            Origin(table, child, (id_, child.id), f"through-{side}-part"),
                            paths=((id_, child.id),),
                        )
                        for child in subfields
                        if not child.is_temporal_range
                    )
            columns.extend(
                Column(
                    to_snake_case(child.shortname),
                    child.type,
                    Origin(table, child, (source.id, child.id), "relation-attribute"),
                    paths=((source.id, child.id),),
                )
                for child in source.subfields
                if child.id in source.relation_attributes
            )
        result.append(
            (
                f"{table.id}_{source.id}",
                f"{table.shortname}_{source.shortname}",
                Origin(table, source, (source.id,), "nested" if nested else "through"),
                tuple(columns),
                tuple(relationships),
            )
        )
    return result


def index_name(name: str) -> str:
    if len(name) <= MAX_TABLE_NAME_LENGTH:
        return name
    return hashlib.blake2s(name.encode(), digest_size=20).hexdigest() + TABLE_INDEX_POSTFIX


def _indexes(
    name: str,
    columns: tuple[Column, ...],
    identifiers: tuple[str, ...],
    relationships: tuple[Relationship, ...],
    table: Table,
    *,
    generated: bool = False,
) -> tuple[Index, ...]:
    result = [Index(index_name(f"{name}_identifier_idx"), identifiers)]
    result.extend(
        Index(index_name(f"{name}_{relation.column}_idx"), (relation.column,))
        for relation in relationships
    )
    for column in columns:
        source = column.field
        if source is not None and source.is_geo:
            operators = (
                ((column.name, "gist_geometry_ops_nd"),) if source.srid in SRID_3D else ()
            )
            result.append(
                Index(index_name(f"{name}_{column.name}_idx"), (column.name,), "gist", operators)
            )
    if not generated and table.temporal is not None:
        names = tuple(
            next(column.name for column in columns if column.field is source)
            for source in table.temporal.temporal_fields
        )
        result.append(Index(index_name(f"{name}_temporal_idx"), names))
        result.extend(Index(index_name(f"{name}_{column}_idx"), (column,)) for column in names)
    return tuple(result)


def _column_type_shape(column: Column) -> tuple:
    field = (
        None
        if column.origin.purpose in {"row-key", "parent", "through-source", "through-target"}
        else column.field
    )
    items = field.items if field is not None else None
    array_item_type = ((items.format or items.type) if items is not None else None) or "string"
    return (
        field.format if field is not None else None,
        field.srid if field is not None else None,
        field.multipleof if field is not None else None,
        array_item_type if column.type == "array" else None,
    )


def _shape(table: PhysicalTable) -> tuple:
    """Compare column details so versions share a table only when their layouts match."""
    return tuple(
        (
            column.name,
            column.type,
            column.required,
            column.primary,
            column.origin.path,
            column.paths,
            column.encoding,
            _column_type_shape(column),
            (
                column.relationship.target.dataset.id,
                column.relationship.target.id,
                tuple(field.id for field in column.relationship.target_fields),
                column.relationship.loose,
                column.relationship.side,
            )
            if column.relationship is not None
            else None,
        )
        for column in table.columns
    ), table.indexes


def plan_layout(graph: Graph, deployment: Deployment | None = None) -> Layout:
    """Build consistent table and column mappings for imports, migrations and Django models.

    Keep source fields and physical names together without loading schema files or connecting
    to the database.
    """
    deployment = deployment or Deployment()
    bindings = {}
    origins = {}
    physical = {}
    physical_owners = {}
    for dataset in graph.datasets.values():
        for version in dataset.versions:
            for table in version.tables:
                authored = _columns(table)
                layouts = [
                    (table.id, table.shortname, Origin(table), authored, _relationships(authored)),
                    *_generated(table),
                ]
                for projection, shortname, origin, columns, relationships in layouts:
                    columns = tuple(
                        replace(
                            column,
                            relationship=next(
                                (rel for rel in relationships if rel.column == column.name), None
                            ),
                        )
                        for column in columns
                    )
                    key = (dataset.id, version.id, projection)
                    origins[key] = origin
                    prefix = to_snake_case(dataset.id) if deployment.with_dataset_prefix else ""
                    stem = "_".join(filter(None, (prefix, to_snake_case(shortname))))
                    suffix = f"_{table.version.vmajor}"
                    parent_key = (dataset.id, version.id, table.id)
                    parent_name = (
                        "_".join(filter(None, (prefix, to_snake_case(table.shortname)))) + suffix
                    )
                    overridden_parent = deployment.table_names.get(parent_key, parent_name)
                    if origin.purpose != "authored" and overridden_parent.startswith(parent_name):
                        suffix += overridden_parent[len(parent_name) :]
                    if origin.purpose != "authored":
                        stem = stem[
                            : MAX_TABLE_NAME_LENGTH
                            - len(suffix)
                            - len(list(filter(None, (prefix, shortname))))
                            + 1
                        ]
                    name = deployment.table_names.get(key, stem + suffix)
                    if len(name) > MAX_TABLE_NAME_LENGTH:
                        raise ValueError(
                            f"Table name {name!r} exceeds {MAX_TABLE_NAME_LENGTH} characters."
                        )
                    schema = deployment.schema_names.get(
                        key, deployment.schema_names.get(parent_key, deployment.database_schema)
                    )
                    target = (schema, name)
                    identifiers = (
                        tuple(column.name for column in columns if column.primary)
                        if origin.purpose != "authored"
                        else tuple(
                            next(column.name for column in columns if column.field is identifier)
                            for identifier in table.identifier_fields
                        )
                    )
                    indexes = _indexes(
                        name,
                        columns,
                        identifiers,
                        relationships,
                        table,
                        generated=origin.purpose != "authored",
                    )
                    candidate = PhysicalTable(
                        projection,
                        schema,
                        name,
                        origin,
                        columns,
                        relationships=relationships,
                        constraints=tuple(
                            Constraint(
                                f"{to_snake_case(dataset.id)}_{version.id}_"
                                f"{to_snake_case(table.shortname)}_{table.version.vmajor}_"
                                f"{column.name}_not_contains_slash",
                                column.name,
                                key,
                            )
                            for column in columns
                            if column.primary and column.type == "string"
                        ),
                        indexes=indexes,
                    )
                    if target not in physical:
                        physical[target] = candidate
                        physical_owners[target] = (dataset.id, projection)
                    else:
                        owner = (dataset.id, projection)
                        if physical_owners[target] != owner:
                            raise ValueError(
                                f"Physical table name collision for {schema}.{name}: "
                                f"{physical_owners[target]!r} and {owner!r}."
                            )
                        previous = physical[target]
                        if _shape(previous) != _shape(candidate):
                            previous_bindings = [
                                binding
                                for binding, target_ in bindings.items()
                                if target_ == target
                            ]
                            raise ValueError(
                                f"Conflicting layouts for {schema}.{name}: "
                                f"{previous_bindings!r} and {key!r}."
                            )
                        physical[target] = replace(
                            previous,
                            origins=previous.origins
                            + tuple(
                                value
                                for value in (origin,)
                                if value not in (previous.origin, *previous.origins)
                            ),
                            columns=tuple(
                                replace(
                                    left,
                                    origins=left.origins
                                    + tuple(
                                        value
                                        for value in (right.origin,)
                                        if value not in (left.origin, *left.origins)
                                    ),
                                )
                                for left, right in zip(previous.columns, columns, strict=True)
                            ),
                            constraints=previous.constraints
                            + tuple(
                                item
                                for item in candidate.constraints
                                if item not in previous.constraints
                            ),
                            indexes=previous.indexes
                            + tuple(
                                item
                                for item in candidate.indexes
                                if item not in previous.indexes
                            ),
                        )
                    bindings[key] = target
    return Layout(
        {key: physical[target] for key, target in bindings.items()}, origins, graph.datasets
    )
