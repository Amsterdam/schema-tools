"""Pure PostgreSQL metadata layout for catalog imports.

Authored and nested table descriptions retain canonical graph origins and
version bindings. Record mapping and framework declarations are separate work.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field

from schematools import MAX_TABLE_NAME_LENGTH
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
class Column:
    name: str
    type: str
    origin: Origin
    required: bool = False
    primary: bool = False
    origins: tuple[Origin, ...] = ()

    @property
    def field(self) -> Field | None:
        """Return the authored field behind this column, if one exists."""
        return self.origin.field


@dataclass(frozen=True)
class PhysicalTable:
    id: str
    schema: str
    name: str
    origin: Origin
    columns: tuple[Column, ...]
    origins: tuple[Origin, ...] = ()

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


@dataclass(frozen=True)
class Layout:
    bindings: Mapping[tuple[str, str, str], PhysicalTable]
    origins: Mapping[tuple[str, str, str], Origin]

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

    def dataset(self, dataset: str) -> Dataset:
        """Resolve a dataset ID to its graph object or raise LookupError if it is absent."""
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
    return Column(
        name,
        field.type,
        Origin(field.table, field, path),
        field.required,
        primary,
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
            )
        )
    result.extend(_stored_columns(table.fields))
    return tuple(result)


def _generated(table: Table) -> list[tuple[str, str, Origin, tuple[Column, ...]]]:
    """Describe nested tables for object arrays, including row keys and parent links."""
    result = []
    for source in table.fields:
        if not source.is_array_of_objects or source.relation is not None:
            continue
        parent_type = "string" if table.has_composite_key else table.identifier_fields[0].type
        columns = (
            Column(
                "id",
                "integer/autoincrement",
                Origin(table, source, (source.id,), "row-key"),
                True,
                True,
            ),
            Column(
                "parent_id",
                parent_type,
                Origin(table, source, (), "parent"),
            ),
            *_stored_columns(source.subfields, child=True),
        )
        result.append(
            (
                f"{table.id}_{source.id}",
                f"{table.shortname}_{source.shortname}",
                Origin(table, source, (source.id,), "nested"),
                columns,
            )
        )
    return result


def _shape(table: PhysicalTable) -> tuple:
    """Extract column metadata for checking whether version bindings can share a table."""
    return tuple(
        (
            column.name,
            column.type,
            column.required,
            column.primary,
            column.origin.path,
        )
        for column in table.columns
    )


def plan_layout(graph: Graph, deployment: Deployment | None = None) -> Layout:
    """Resolve catalog table/column metadata without loading or database I/O."""
    deployment = deployment or Deployment()
    bindings = {}
    origins = {}
    physical = {}
    physical_owners = {}
    for dataset in graph.datasets.values():
        for version in dataset.versions:
            for table in version.tables:
                layouts = [
                    (table.id, table.shortname, Origin(table), _columns(table)),
                    *_generated(table),
                ]
                for projection, shortname, origin, columns in layouts:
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
                    candidate = PhysicalTable(projection, schema, name, origin, columns)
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
                            raise ValueError(
                                f"Conflicting layouts for {schema}.{name} in {key!r}."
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
                        )
                    bindings[key] = target
    return Layout({key: physical[target] for key, target in bindings.items()}, origins)
