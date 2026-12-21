"""Django table models from resolved graph/layout inputs, without catalog loading."""

from __future__ import annotations

from typing import Any, cast

from django.contrib.gis.db import models
from django.contrib.postgres.fields import ArrayField
from django.db.models import CheckConstraint, Q
from django.db.models.base import ModelBase

from schematools.contrib.django import app_config, factories
from schematools.contrib.django.factories import JSON_TYPE_TO_DJANGO
from schematools.contrib.django.models import (
    CompositeForeignKeyField,
    DynamicModel,
    LooseRelationField,
)
from schematools.db.layout import Column, Layout, PhysicalTable, Relationship
from schematools.domain.graph.objects import Field
from schematools.naming import to_snake_case

Binding = tuple[str, str, str]


def _attribute(field: Field) -> str:
    """Name nested fields after their parent too, so model attributes don't collide."""
    if field.parent_field is not None and field.parent_field.is_object:
        return to_snake_case(f"{field.parent_field.id}_{field.id}")
    return to_snake_case(field.id)


def column_attribute(table: PhysicalTable, column: Column) -> str:
    """Use stable model names so authored fields needn't match physical column names."""
    origin = column.origin
    if origin.purpose == "parent":
        return "parent"
    if origin.purpose in {"row-key", "composite-key"}:
        return "id"
    if origin.field is None:
        raise ValueError(f"Column {column.name!r} has no naming origin.")
    if origin.purpose == "through-source":
        return to_snake_case(table.origin.table.id)
    if origin.purpose == "through-target":
        return to_snake_case(origin.field.id)
    if origin.purpose.startswith("through-"):
        return to_snake_case("_".join(origin.path))
    if origin.purpose == "relation-attribute" or table.origin.purpose == "nested":
        return to_snake_case(origin.field.id)
    return _attribute(origin.field)


def db_table(table: PhysicalTable) -> str:
    """Quote names that include a schema so SQL reaches the intended table."""
    return table.name if table.schema == "public" else f'"{table.schema}"."{table.name}"'


class GraphModelFactory:
    """Build Django models from one layout so creation and migrations use the same mappings."""

    def __init__(self, layout: Layout):
        """Keep the layout so every model uses the same table names and identities."""
        self.layout = layout

    def build_model(
        self,
        binding: Binding,
        *,
        managed: bool = False,
        use_fk_fields: bool = True,
        app_label: str | None = None,
    ) -> type[DynamicModel]:
        """Register a model so table creation and migration planning use the same fields."""
        dataset_id, version, projection = binding
        physical = self.layout.table(*binding)
        origin = self.layout.origin(*binding)
        table = origin.table
        app_label = app_label or f"{dataset_id}_{version}"
        fields = {}
        for column in physical.columns:
            attribute = column_attribute(physical, column)
            field = self._column_field(physical, column, version, use_fk_fields)
            field.name = attribute
            fields[attribute] = field
        constraints = []
        constraint_binding = self.layout.representative(physical)
        for item in physical.constraints:
            if item.binding == constraint_binding:
                attribute = column_attribute(physical, physical.column(item.column))
                constraints.append(
                    CheckConstraint(
                        condition=~Q(**{f"{attribute}__contains": "/"}), name=item.name
                    )
                )
        meta = type(
            "Meta",
            (),
            {
                "managed": managed,
                "db_table": db_table(physical),
                "app_label": app_label,
                "verbose_name": (table.title or projection).capitalize(),
                "ordering": (
                    [_attribute(field) for field in table.identifier_fields]
                    if origin.purpose == "authored"
                    else ["id"]
                ),
                "constraints": constraints,
            },
        )
        model = cast(
            type[DynamicModel],
            ModelBase(
                to_snake_case(projection),
                (DynamicModel,),
                {
                    **fields,
                    "__doc__": table.description or "",
                    "_dataset": table.dataset,
                    "_dataset_schema": table.dataset,
                    "_table_schema": table,
                    "_projection": physical,
                    "_dataset_versions": [
                        key[1]
                        for key, target in self.layout.bindings.items()
                        if key[0] == dataset_id and target is physical
                    ],
                    "_display_field": (
                        _attribute(table.display_field)
                        if table.display_field
                        else None
                    ),
                    "_is_temporal": origin.purpose == "authored" and table.is_temporal,
                    "CREATION_COUNTER": factories.MODEL_CREATION_COUNTER,
                    "__module__": f"dso_api.dynamic_api.{app_label}.models",
                    "Meta": meta,
                },
            ),
        )
        app_config.register_model(app_label, model)
        return model

    def _column_field(
        self, table: PhysicalTable, column: Column, version: str, use_fk: bool
    ) -> models.Field:
        """Map each column to a Django field so models reflect the planned database schema."""
        source = column.field
        description = source.description if source is not None else None
        attribute = column_attribute(table, column)
        kwargs: dict[str, Any] = {
            "primary_key": column.primary,
            "verbose_name": source.title if source is not None else None,
            "help_text": description or "",
            "db_column": column.name if column.name != attribute else None,
            "db_comment": description.replace("%", "%%") if description else None,
        }
        if not column.primary:
            kwargs["null"] = not column.required
        relation = column.relationship
        if relation is not None and use_fk:
            return self._foreign_key(table, column, relation, version, kwargs)
        storage = column.storage_type(use_fk_fields=use_fk)
        try:
            cls = JSON_TYPE_TO_DJANGO[storage.kind]
        except KeyError as exc:
            raise RuntimeError(
                f"Unsupported type {storage.kind!r} for {table.name}.{column.name}."
            ) from exc
        if issubclass(cls, ArrayField):
            items = source.items if source is not None else None
            item_type = (items.format or items.type) if items is not None else None
            item_type = item_type or "string"
            try:
                item_cls = JSON_TYPE_TO_DJANGO[item_type]
            except KeyError as exc:
                raise RuntimeError(
                    f"Unsupported array item type {item_type!r} for "
                    f"{table.name}.{column.name}."
                ) from exc
            kwargs["base_field"] = item_cls()
        if issubclass(cls, models.GeometryField):
            kwargs.update(
                srid=storage.srid,
                dim=storage.dimension,
                geography=False,
                db_index=True,
            )
        return cls(**kwargs)

    def _foreign_key(
        self,
        table: PhysicalTable,
        column: Column,
        relation: Relationship,
        version: str,
        kwargs: dict[str, Any],
    ) -> models.Field:
        """Keep relation details in Django's state without adding constraints we don't intend."""
        target = relation.target
        target_version = (
            version
            if target.dataset.id == table.origin.table.dataset.id
            else target.dataset.default_version
        )
        kwargs.update(
            to=f"{target.dataset.id}_{target_version}.{to_snake_case(target.id)}",
            on_delete=models.CASCADE if column.required else models.SET_NULL,
            db_column=column.name,
            db_constraint=False,
            related_name="+",
        )
        if column.type == "object" and target.has_composite_key:
            kwargs["to_fields"] = [_attribute(field) for field in relation.target_fields]
            cls = CompositeForeignKeyField
        elif column.primary:
            cls = models.OneToOneField
        elif relation.loose:
            cls = LooseRelationField
            kwargs["to_field"] = _attribute(relation.target_fields[0])
        else:
            cls = models.ForeignKey
        return cls(**kwargs)
