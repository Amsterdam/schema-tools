"""SQLAlchemy and compatibility-view adapters for resolved relational layouts."""

from __future__ import annotations

import logging
import numbers
from collections.abc import Mapping
from decimal import Decimal

from geoalchemy2.types import Geometry
from psycopg import sql
from sqlalchemy import JSON, BigInteger, Boolean, Date, DateTime, Float, Numeric, String, Time
from sqlalchemy.sql.schema import Column, Index, MetaData, Table
from sqlalchemy.types import ARRAY, TypeEngine

from schematools import SRID_3D
from schematools.db.layout import Column as PhysicalColumn
from schematools.db.layout import (
    Deployment,
    Layout,
    PhysicalTable,
    index_name,
    plan_layout,
)
from schematools.db.layout import Index as LayoutIndex
from schematools.domain.graph.objects import Dataset, Graph
from schematools.naming import to_snake_case
from schematools.projection_inputs import legacy_projection_inputs
from schematools.types import DatasetSchema, DatasetTableSchema

logger = logging.getLogger(__name__)


def tables_factory(
    dataset: DatasetSchema | Dataset,
    metadata: MetaData | None = None,
    db_table_names: dict[str, str | None] | None = None,
    db_schema_names: dict[str, str | None] | None = None,
    limit_tables_to: set | None = None,
    version: str | None = None,
    *,
    layout: Layout | None = None,
) -> dict[str, Table]:
    """Translate a dataset-version layout, including generated projections.

    Legacy inputs and name overrides are normalized before planning. Callers with
    a shared layout must resolve deployment overrides there, not in this adapter.
    """
    selected_version = version or dataset.default_version
    if layout is None:
        graph = (
            legacy_projection_inputs(dataset).graph
            if isinstance(dataset, DatasetSchema)
            else Graph([dataset])
        )
        node = graph.get_dataset(dataset.id)
        default = plan_layout(graph)

        def overrides(values: Mapping[str, str | None]):
            by_id = {to_snake_case(key): value for key, value in values.items()}
            return {
                (node.id, selected_version, table.id): by_id[to_snake_case(table.id)]
                for table in default.version(node.id, selected_version).values()
                if by_id.get(to_snake_case(table.id)) is not None
            }

        layout = (
            plan_layout(
                graph,
                Deployment(
                    table_names=overrides(db_table_names or {}),
                    schema_names=overrides(db_schema_names or {}),
                ),
            )
            if db_table_names or db_schema_names
            else default
        )
    elif db_table_names or db_schema_names:
        raise ValueError("Physical overrides must be resolved in the supplied layout.")
    metadata = metadata or MetaData()
    projections = layout.version(dataset.id, selected_version)
    if limit_tables_to is not None:
        table_ids = set(projections)
        invalid = set(limit_tables_to) - table_ids - {to_snake_case(id) for id in table_ids}
        if invalid:
            raise ValueError(
                f"limit_tables_to has invalid entries: {', '.join(sorted(invalid))}. "
                f"Available are: {', '.join(sorted(table_ids))}"
            )
        limit_tables_to = {to_snake_case(id) for id in limit_tables_to}

    tables = {}
    for physical in projections.values():
        if limit_tables_to is not None and not (
            to_snake_case(physical.id) in limit_tables_to
            or physical.origin.purpose == "nested"
            and to_snake_case(physical.origin.table.id) in limit_tables_to
        ):
            continue
        table = Table(
            physical.name,
            metadata,
            *[_column_factory(column) for column in physical.columns],
            comment=physical.origin.table.description,
            schema=physical.schema,
            extend_existing=True,
        )
        setattr(table, "dataset_table", physical.origin.table)  # noqa: B010
        table.info["projection"] = physical
        tables[physical.id] = table
    return tables


def _column_type(column: PhysicalColumn) -> TypeEngine:
    source = column.field
    if source is not None and column.origin.purpose not in {
        "row-key",
        "parent",
        "through-source",
        "through-target",
    }:
        if source.is_geo:
            geometry = source.type.rsplit("/", 1)[-1].removesuffix(".json").upper()
            is_3d = source.srid in SRID_3D
            return Geometry(
                geometry_type=f"{geometry}Z" if is_3d else geometry,
                srid=source.srid if source.srid is not None else -1,
                dimension=3 if is_3d else 2,
                spatial_index=False,
            )
        if source.format is not None:
            try:
                return {
                    "date": Date(),
                    "date-time": DateTime(),
                    "time": Time(),
                    "uri": String(),
                    "email": String(),
                    "json": JSON(),
                    "blob-azure": String(),
                }[source.format]
            except KeyError as exc:
                raise ValueError(f"Unsupported storage format {source.format!r}.") from exc
        if source.multipleof is not None:
            multiple = source.multipleof
            if (
                isinstance(multiple, numbers.Number)
                and str(multiple).count("1") == 1
                and str(multiple).endswith("1")
            ):
                exponent = Decimal(str(multiple)).as_tuple().exponent
                if not isinstance(exponent, int):
                    raise ValueError(f"Non-finite multipleOf {multiple!r}.")
                return Numeric(precision=12, scale=abs(exponent))
            return Numeric()
    type_ = column.type
    if type_.endswith("/definitions/id") or "/definitions/" in type_:
        type_ = "string"
    elif type_ == "integer/autoincrement":
        type_ = "bigint"
    type_ = {
        "integer": "bigint",
        "number": "float",
        "object": "string",
        "string/autoincrement": "string",
    }.get(type_, type_)
    try:
        return {
            "string": String(),
            "bigint": BigInteger(),
            "boolean": Boolean(),
            "float": Float(),
            "date": Date(),
            "time": Time(),
            "date-time": DateTime(),
            "json": JSON(),
            "array": ARRAY(String),
        }[type_]
    except KeyError:
        raise NotImplementedError(
            f"Column {column.name!r} has unsupported storage type {type_!r}."
        ) from None


def _column_factory(column: PhysicalColumn) -> Column:
    sql_type = _column_type(column)
    return Column(
        column.name,
        sql_type,
        comment=column.field.description if column.field else None,
        nullable=not (column.required or column.primary),
        primary_key=column.primary,
        autoincrement=column.autoincrement if column.primary else "auto",
    )


def views_factory(
    dataset: DatasetSchema | Dataset, tables: dict[str, Table]
) -> dict[str, sql.Composed]:
    """Create public/default-deployment compatibility views over resolved targets."""
    graph = (
        legacy_projection_inputs(dataset).graph
        if isinstance(dataset, DatasetSchema)
        else Graph([dataset])
    )
    defaults = plan_layout(graph).version(dataset.id, dataset.default_version)
    if set(defaults) != set(tables):
        raise ValueError(f"mismatch: dataset_tables has {set(defaults)}, tables has {set(tables)}")
    return {
        id: sql.SQL(
            'CREATE OR REPLACE VIEW "public".{view} AS SELECT * FROM {schema}.{table};'
        ).format(
            view=sql.Identifier(defaults[id].name),
            schema=sql.Identifier(table.info["projection"].schema),
            table=sql.Identifier(table.name),
        )
        for id, table in tables.items()
    }


def index_factory(
    dataset_table: DatasetTableSchema | PhysicalTable,
    metadata: MetaData | None = None,
    db_table_name: str | None = None,
    db_schema_name: str | None = None,
    *,
    layout: Layout | None = None,
) -> dict[str, list[Index]]:
    """Translate shared index definitions for the selected table and its through tables.

    Legacy tables are resolved within a dataset version containing their table version.
    A missing metadata table is expected when importing a limited selection.
    Missing columns are not: they indicate incompatible projection metadata.
    """
    if isinstance(dataset_table, PhysicalTable):
        physical = dataset_table
    else:
        dataset = dataset_table.dataset
        version = next(
            (
                version_id
                for version_id, version_schema in dataset.versions.items()
                if any(
                    table.id == dataset_table.id and table.version == dataset_table.version
                    for table in version_schema.get_tables(
                        include_nested=dataset_table.nested_table,
                        include_through=dataset_table.through_table,
                    )
                )
            ),
            None,
        )
        if version is None:
            raise ValueError(
                f"Table {dataset_table.id!r} version {dataset_table.version} "
                f"does not belong to a version of dataset {dataset.id!r}."
            )
        key = (dataset.id, version, dataset_table.id)
        if layout is None:
            graph = legacy_projection_inputs(dataset).graph
            layout = plan_layout(
                graph,
                Deployment(
                    table_names={key: db_table_name} if db_table_name is not None else {},
                    schema_names={key: db_schema_name} if db_schema_name is not None else {},
                ),
            )
        physical = layout.table(*key)
    targets = [(physical, physical.indexes)]
    if layout is not None and physical.origin.purpose == "authored":
        targets.extend(
            (
                table,
                tuple(
                    LayoutIndex(
                        index_name(f"{table.schema}.{table.name}_{rel.column}_idx"),
                        (rel.column,),
                    )
                    for rel in table.relationships
                ),
            )
            for table in layout.tables
            if table.origin.table is physical.origin.table and table.origin.purpose == "through"
        )
    result = {}
    metadata = metadata or MetaData()
    for target, definitions in targets:
        table = metadata.tables.get(f"{target.schema}.{target.name}")
        if table is None:
            logger.warning(
                "Table '%s.%s' not found...skipping index creation", target.schema, target.name
            )
            continue
        result[target.name] = [
            Index(
                item.name,
                *(table.c[name] for name in item.columns),
                postgresql_using=item.method,
                postgresql_ops=dict(item.operators),
            )
            for item in definitions
        ]
    return result
