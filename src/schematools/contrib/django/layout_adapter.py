"""Django-specific realization of physical layout metadata."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

from django.conf import settings
from django.contrib.gis.db import models
from django.contrib.postgres.fields import ArrayField
from django.db.models import CheckConstraint, Q

from schematools import SRID_3D
from schematools.db.layout import Column, Layout, PhysicalTable
from schematools.domain.graph.objects import Field
from schematools.naming import to_snake_case

JSON_TYPE_TO_DJANGO = {
    "string": models.CharField,
    "integer": models.BigIntegerField,
    "integer/autoincrement": models.AutoField,
    "string/autoincrement": models.CharField,
    "datetime": models.DateTimeField,
    "number": models.FloatField,
    "boolean": models.BooleanField,
    "array": ArrayField,
    "date": models.DateField,
    "time": models.TimeField,
    "date-time": models.DateTimeField,
    "uri": models.URLField,
    "email": models.EmailField,
    "blob-azure": models.CharField,
    "json": models.JSONField,
    "/definitions/id": models.IntegerField,
    "/definitions/schema": models.CharField,
    **{
        f"https://geojson.org/schema/{name}.json": getattr(models, f"{name}Field")
        for name in (
            "Geometry",
            "Point",
            "MultiPoint",
            "Polygon",
            "MultiPolygon",
            "LineString",
            "MultiLineString",
            "GeometryCollection",
        )
    },
}
_STORAGE_FIELD_PURPOSES = {"row-key", "parent", "through-source", "through-target"}


def django_type_key(column: Column, use_fk_fields: bool = True) -> str:
    relation = column.relationship
    if relation is not None:
        target = relation.target
        if use_fk_fields:
            if target.has_composite_key and not relation.loose:
                return "string"
            field = relation.target_fields[0] if relation.loose else target.identifier_fields[0]
            return _django_type_key_for_field(field)
        if column.type == "object":
            return _django_type_key_for_field(target.identifier_fields[0])
    source = column.field
    if source is not None and column.origin.purpose not in _STORAGE_FIELD_PURPOSES:
        return _django_type_key_for_field(source)
    return _django_type_key_for_schema(column.type)


def _django_type_key_for_field(field: Field) -> str:
    if field.relation is not None and field.type == "object":
        return _django_type_key_for_field(field.relation.target.identifier_fields[0])
    if field.is_geo:
        return field.type
    if field.format is not None:
        return field.format
    return _django_type_key_for_schema(field.type)


def _django_type_key_for_schema(type_: str) -> str:
    if type_.startswith(settings.SCHEMA_DEFS_URL):
        type_ = urlparse(type_).fragment
    if type_.endswith("/definitions/id"):
        return "/definitions/id"
    if "/definitions/" in type_:
        return "string"
    return {
        "object": "string",
        "string/autoincrement": "string",
    }.get(type_, type_)


def django_field_class(type_: str) -> type[models.Field]:
    if type_.startswith(settings.SCHEMA_DEFS_URL):
        type_ = urlparse(type_).fragment
    try:
        return JSON_TYPE_TO_DJANGO[type_]
    except KeyError as exc:
        raise RuntimeError(f"Unsupported field type: {type_}.") from exc


def array_item_type(column: Column) -> str:
    source = column.field
    items = source.items if source is not None else None
    item_type = (items.format or items.type) if items is not None else None
    return item_type or "string"


def geometry_options(field: Field) -> dict[str, Any]:
    return {"srid": field.srid, "dim": 3 if field.srid in SRID_3D else 2}


def slash_constraints(
    layout: Layout,
    binding: tuple[str, str, str],
    attribute_for_column: Callable[[PhysicalTable, Column], str],
) -> list[CheckConstraint]:
    dataset_id, version, _ = binding
    table = layout.origin(*binding).table
    physical = layout.table(*binding)
    return [
        CheckConstraint(
            condition=~Q(
                **{
                    (
                        f"{attribute_for_column(physical, physical.column(column.name))}"
                        "__contains"
                    ): "/"
                }
            ),
            name=(
                f"{to_snake_case(dataset_id)}_{version}_{to_snake_case(table.shortname)}_"
                f"{table.version.vmajor}_{column.name}_not_contains_slash"
            ),
        )
        for column in physical.columns
        if column.primary and column.type == "string"
    ]
