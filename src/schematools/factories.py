"""SQLAlchemy and compatibility-view adapters for resolved relational layouts."""

from __future__ import annotations

import numbers
from decimal import Decimal

from geoalchemy2.types import Geometry
from sqlalchemy import JSON, BigInteger, Boolean, Date, DateTime, Float, Numeric, String, Time
from sqlalchemy.sql.schema import Column, MetaData, Table
from sqlalchemy.types import ARRAY, TypeEngine

from schematools import SRID_3D
from schematools.db.layout import Column as PhysicalColumn
from schematools.db.layout import Layout, plan_layout
from schematools.domain.graph.objects import Dataset, Graph
from schematools.naming import to_snake_case
from schematools.projection_inputs import legacy_projection_inputs
from schematools.types import DatasetSchema


def tables_factory(
    dataset: DatasetSchema | Dataset,
    metadata: MetaData | None = None,
    limit_tables_to: set | None = None,
    version: str | None = None,
    *,
    layout: Layout | None = None,
) -> dict[str, Table]:
    """Translate a dataset-version layout, including generated projections.

    Legacy inputs are normalized before planning. Callers with a shared layout
    must resolve deployment overrides there, not in this adapter.
    """
    selected_version = version or dataset.default_version
    if layout is None:
        graph = (
            legacy_projection_inputs(dataset).graph
            if isinstance(dataset, DatasetSchema)
            else Graph([dataset])
        )
        layout = plan_layout(graph)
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
