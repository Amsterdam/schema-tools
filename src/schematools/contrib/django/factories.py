from __future__ import annotations

from collections.abc import Collection
from typing import Any, Generic, TypeVar, cast

from django.apps import apps
from django.contrib.gis.db import models
from django.contrib.postgres.fields import ArrayField
from django.db.models.base import ModelBase
from factory import LazyAttribute
from factory.declarations import BaseDeclaration

from schematools.contrib.django import app_config, signals
from schematools.db.layout import Column, Layout, PhysicalTable, Relationship, plan_layout
from schematools.domain.graph.objects import Dataset as GraphDataset
from schematools.domain.graph.objects import Field, Graph, Table
from schematools.naming import to_snake_case
from schematools.projection_inputs import legacy_projection_inputs
from schematools.types import DatasetSchema, DatasetTableSchema

from .layout_adapter import (
    django_field_class,
    django_type_key,
    geometry_options,
    slash_constraints,
)
from .mockers import DynamicModelMocker
from .models import (
    CompositeForeignKeyField,
    Dataset,
    DynamicModel,
    LooseRelationField,
    LooseRelationManyToManyField,
)

M = TypeVar("M", bound=DynamicModel)
MODEL_CREATION_COUNTER = 1
MODEL_MOCKER_CREATION_COUNTER = 1


def remove_dynamic_models() -> None:
    """Unregister dynamic models and invalidate Django's model registry cache.

    References held by application code are not cleared. Use
    :func:`is_dangling_model` to identify model classes from an earlier registry
    generation.
    """
    virtual_apps = [
        name
        for name, config in apps.app_configs.items()
        if isinstance(config, app_config.VirtualAppConfig)
    ]
    for app_label in virtual_apps:
        del apps.all_models[app_label]
        del apps.app_configs[app_label]
    # Dynamic models can also be registered under ordinary app configurations.
    for app_label, app_models in apps.all_models.items():
        dynamic_models = [
            name for name, model in app_models.items() if issubclass(model, DynamicModel)
        ]
        for model_name in dynamic_models:
            del app_models[model_name]
            del apps.app_configs[app_label].models[model_name]
    # Other integrations may cache data derived from registered dynamic models.
    signals.dynamic_models_removed.send(sender=None)
    # Django caches relation metadata as well as model lookups.
    apps.clear_cache()
    # Existing references can detect that their model belongs to the old registry.
    global MODEL_CREATION_COUNTER
    MODEL_CREATION_COUNTER += 1


def is_dangling_model(model: type[DynamicModel]) -> bool:
    """Return whether a model was created before the current registry generation."""
    return model.CREATION_COUNTER < MODEL_CREATION_COUNTER


def _attribute(field: Field) -> str:
    if field.parent_field is not None and field.parent_field.is_object:
        return to_snake_case(f"{field.parent_field.id}_{field.id}")
    return to_snake_case(field.id)


def column_attribute(table: PhysicalTable, column: Column) -> str:
    """ORM names follow authored names, never SQL shortnames."""
    origin = column.origin
    if origin.purpose == "parent":
        return "parent"
    if origin.purpose in {"row-key", "composite-key"}:
        return "id"
    if origin.field is None:
        raise ValueError(f"Column {column.name!r} has no authored naming origin.")
    if origin.purpose.startswith("through-"):
        if origin.purpose == "through-source":
            return to_snake_case(table.origin.table.id)
        if origin.purpose == "through-target":
            source = table.origin.field
            if source is None:
                raise ValueError(f"Through projection {table.id!r} has no field origin.")
            return to_snake_case(source.id)
        return to_snake_case("_".join(origin.path))
    if origin.purpose == "relation-attribute":
        return to_snake_case(origin.field.id)
    return _attribute(origin.field)


class DjangoModelFactory(Generic[M]):
    """Build versioned Django models from a graph's relational projection.

    A shared layout can be supplied to reuse planning; otherwise it is planned
    from the graph dataset. Dataset wrappers remain supported through a temporary
    legacy-input adapter.
    """

    def __init__(
        self,
        dataset: Dataset | GraphDataset,
        base_app_name: str | None = None,
        base_model: type[M] | None = None,
        *,
        layout: Layout | None = None,
    ):
        self.dataset = dataset
        self.legacy_schema: DatasetSchema | None = None
        if isinstance(dataset, GraphDataset):
            self.schema = dataset
            self.layout = layout or plan_layout(Graph([dataset]))
        else:
            self.legacy_schema = dataset.schema
            if layout is None:
                inputs = legacy_projection_inputs(self.legacy_schema)
                self.schema = inputs.graph.get_dataset(self.legacy_schema.id)
                self.layout = plan_layout(inputs.graph)
            else:
                self.schema = layout.dataset(self.legacy_schema.id)
                self.layout = layout
        self.base_model = base_model or DynamicModel
        self.base_app_name = base_app_name or "dso_api.dynamic_api"
        self.models: list[type[M]] = []
        self._current_version = self.schema.default_version

    def set_version(self, version: str) -> None:
        """Select the version used by subsequent model builds and relation targets."""
        self.schema.get_version(version)
        self._current_version = version

    def build_models(self, *, use_fk_fields: bool = True) -> list[type[M]]:
        """Build Django models for every table projection in every dataset version.

        The active version is updated before each build so relations resolve to
        models from the corresponding version.
        """
        for version in self.schema.versions:
            self._current_version = version.id
            for table in self.layout.version(self.schema.id, version.id).values():
                self.models.append(self.build_model(table, use_fk_fields=use_fk_fields))
        return self.models

    def build_model(
        self,
        table_schema: DatasetTableSchema | Table | PhysicalTable,
        meta_options: dict[str, Any] | None = None,
        *,
        use_fk_fields: bool = True,
    ) -> type[M]:
        """Build a Django model for a table in the active dataset version.

        Inputs may be a catalog table, graph table, or already-resolved physical
        table. ``meta_options`` overrides generated Django ``Meta`` attributes.
        """
        physical = (
            table_schema
            if isinstance(table_schema, PhysicalTable)
            else self.layout.table(self.schema.id, self._current_version, table_schema.id)
        )
        table = self.layout.origin(self.schema.id, self._current_version, physical.id).table
        fields = {}
        binding = (self.schema.id, self._current_version, physical.id)
        constraints = slash_constraints(self.layout, binding, column_attribute)
        for column in physical.columns:
            attribute = column_attribute(physical, column)
            model_field = self._column_field(physical, column, use_fk_fields)
            model_field.name = attribute
            setattr(model_field, "field_schema", column.field or column.origin)  # noqa: B010
            setattr(model_field, "projection_column", column)  # noqa: B010
            fields[attribute] = model_field
        if physical.origin.purpose == "authored":
            for field in table.fields:
                if field.nm_relation is not None:
                    fields[_attribute(field)] = self._many_to_many(field)
        ordering = (
            [_attribute(field) for field in table.identifier_fields]
            if physical.origin.purpose == "authored"
            else ["id"]
        )
        app_label = self.get_app_label(self.schema)
        original = table
        if self.legacy_schema is not None:
            # Retain API metadata until the schema-document/API caller migration.
            original = self.legacy_schema.get_version(self._current_version).get_table_by_id(
                physical.id
            )
        display = (
            (
                "id"
                if table.display_identifier
                else _attribute(table.display_field)
                if table.display_field is not None
                else None
            )
            if physical.origin.purpose == "authored"
            else None
        )
        meta = type(
            "Meta",
            (),
            {
                "managed": False,
                "db_table": physical.name
                if physical.schema == "public"
                else f'"{physical.schema}"."{physical.name}"',
                "app_label": app_label,
                "verbose_name": (table.title or physical.id).capitalize(),
                "ordering": ordering,
                "constraints": constraints,
                **(meta_options or {}),
            },
        )
        model = cast(
            type[M],
            ModelBase(
                self.get_model_name(physical),
                (self.base_model,),
                {
                    **fields,
                    "__doc__": table.description or "",
                    "_dataset": self.dataset,
                    "_dataset_versions": [
                        version.id
                        for version in self.schema.versions
                        if self.layout.version(self.schema.id, version.id).get(physical.id)
                        is physical
                    ],
                    "_table_schema": original,
                    "_dataset_schema": self.legacy_schema or self.schema,
                    "_projection": physical,
                    "_display_field": display,
                    "_is_temporal": table.is_temporal
                    if physical.origin.purpose == "authored"
                    else False,
                    "CREATION_COUNTER": MODEL_CREATION_COUNTER,
                    "__module__": f"{self.base_app_name}.{app_label}.models",
                    "Meta": meta,
                },
            ),
        )
        app_config.register_model(app_label, model)
        return model

    def get_model_name(self, table_schema: DatasetTableSchema | Table | PhysicalTable) -> str:
        """Use the logical table/projection ID for the Django model name."""
        return to_snake_case(table_schema.id)

    def get_app_label(self, schema: GraphDataset) -> str:
        """Use the active version locally and the target dataset's default version."""
        version = self._current_version if schema.id == self.schema.id else schema.default_version
        return f"{schema.id}_{version}"

    def _field_class(self, type_: str, format_: str | None = None) -> type[models.Field]:
        """Resolve a schema type or format to its Django field class."""
        return django_field_class(format_ or type_)

    def _column_field(self, table: PhysicalTable, column: Column, use_fk: bool) -> models.Field:
        """Translate a planned physical column into a Django field."""
        source = column.field
        description = source.description if source is not None else None
        attribute = column_attribute(table, column)
        kwargs: dict[str, Any] = {
            "primary_key": column.primary,
            "verbose_name": source.title if source is not None else None,
            "help_text": description or "",
            "db_column": column.name if column.name != attribute else None,
            # Escape percent signs because Django's migration handling treats them specially.
            "db_comment": description.replace("%", "%%") if description else None,
        }
        if not column.primary:
            kwargs["null"] = not column.required
        relation = next((rel for rel in table.relationships if rel.column == column.name), None)
        if relation is not None and use_fk:
            return self._foreign_key(table, column, relation, kwargs)
        if column.autoincrement:
            cls = models.AutoField
        else:
            cls = django_field_class(django_type_key(column, use_fk))
        if issubclass(cls, ArrayField):
            kwargs["base_field"] = models.CharField()
        if issubclass(cls, models.GeometryField):
            if source is None or not source.is_geo:
                raise ValueError(f"Missing geometry origin for {table.id}.{column.name}.")
            kwargs.update(
                **geometry_options(source),
                geography=False,
                db_index=True,
                spatial_index=True,
            )
        return cls(**kwargs)

    def _foreign_key(
        self, table: PhysicalTable, column: Column, relation: Relationship, kwargs: dict
    ) -> models.Field:
        """Create ORM navigation for a planned relation without a database FK constraint."""
        kwargs.update(
            to=f"{self.get_app_label(relation.target.dataset)}.{self.get_model_name(relation.target)}",
            on_delete=models.CASCADE if column.required else models.SET_NULL,
            db_column=column.name,
            # ORM navigation does not imply a deployed database constraint.
            db_constraint=False,
            related_name=self._reverse_name(table, column, relation),
        )
        if not column.primary:
            kwargs["db_index"] = True
        if column.type == "object" and relation.target.has_composite_key:
            # Target the authored identifier components rather than the row key.
            kwargs["to_fields"] = [_attribute(field) for field in relation.target_fields]
            cls = CompositeForeignKeyField
        elif column.primary:
            cls = models.OneToOneField
        elif relation.loose:
            cls = LooseRelationField
            # A loose relation addresses one component of the target identifier.
            kwargs["to_field"] = _attribute(relation.target_fields[0])
        else:
            cls = models.ForeignKey
        return cls(**kwargs)

    def _reverse_name(self, table: PhysicalTable, column: Column, relation: Relationship) -> str:
        """Choose the reverse accessor for authored, nested, and through-table relations."""
        field = table.origin.field
        if table.origin.purpose != "authored" and field is None:
            raise ValueError(f"Generated projection {table.id!r} has no field origin.")
        if table.origin.purpose == "nested":
            if field is None:
                raise ValueError(f"Nested projection {table.id!r} has no field origin.")
            return to_snake_case(field.id)
        if table.origin.purpose == "through":
            if field is None:
                raise ValueError(f"Through projection {table.id!r} has no field origin.")
            # Each end of a generated through table needs a distinct reverse accessor.
            prefix = f"{to_snake_case(self.get_app_label(self.schema))}_rev_m2m_"
            if relation.side == "source":
                return prefix + to_snake_case(field.id)
            if field.reverse_relation is not None:
                return prefix + to_snake_case(field.reverse_relation.id)
            # Include both IDs to avoid collisions, including for self-relations.
            return prefix + to_snake_case(f"{table.id}_via_{field.id}")
        source = column.field
        if source is None:
            raise ValueError(f"Relation column {column.name!r} has no field origin.")
        # '+' suppresses the public reverse accessor; Django still tracks the relation.
        return (
            to_snake_case(source.reverse_relation.id)
            if source.reverse_relation is not None
            else "+"
        )

    def _many_to_many(self, field: Field) -> models.ManyToManyField:
        """Build an ORM many-to-many field backed by the layout's through projection."""
        through = self.layout.table(
            self.schema.id, self._current_version, f"{field.table.id}_{field.id}"
        )
        target = field.related_table
        if target is None:
            raise ValueError(f"Relation {field.id!r} has no target.")
        reverse = field.reverse_relation
        related_name = (
            to_snake_case(reverse.id)
            if reverse is not None
            else f"rev_{field.table.id}_{_attribute(field)}+"
        )
        cls = LooseRelationManyToManyField if field.is_loose_relation else models.ManyToManyField
        result = cls(
            f"{self.get_app_label(target.dataset)}.{self.get_model_name(target)}",
            related_name=related_name,
            through=f"{self.get_app_label(self.schema)}.{self.get_model_name(through)}",
            through_fields=[
                column_attribute(through, through.column(rel.column))
                for rel in through.relationships
            ],
        )
        setattr(result, "field_schema", field)  # noqa: B010
        return result


def _get_mock_fields(table: PhysicalTable) -> dict[str, BaseDeclaration]:
    """Create Factory Boy declarations for the columns in a physical table.

    Join-encoded row keys combine ORM attributes resolved from the column's
    layout paths rather than inferred identifier names. Relation values are left
    for the mock-data relation pass.
    """
    from .faker import get_field_factory

    fields = {}
    for column in table.columns:
        attribute = column_attribute(table, column)
        if column.primary and column.encoding == "join":
            parts = tuple(
                column_attribute(table, table.source_column(path)) for path in column.paths
            )
            fields[attribute] = LazyAttribute(
                lambda obj, parts=parts: ".".join(str(getattr(obj, name)) for name in parts)
            )
            continue
        relation = any(rel.column == column.name for rel in table.relationships)
        fields[attribute] = get_field_factory(
            column, autoincrement=column.primary, relation=relation
        )
    return fields


def schema_model_mockers_factory(
    dataset: Dataset | GraphDataset,
    tables: Collection[str] | None = None,
    base_app_name: str | None = None,
    *,
    layout: Layout | None = None,
) -> list[type[DynamicModelMocker]]:
    """Build mocker classes for all projections in the dataset's default version.

    ``tables`` optionally filters the resulting classes by projection ID.
    """
    factory = DjangoModelFactory(
        dataset, base_app_name=base_app_name or "dso_api.dynamic_api", layout=layout
    )
    return [
        _mocker(factory, table)
        for table in factory.layout.version(
            factory.schema.id, factory.schema.default_version
        ).values()
        if tables is None or table.id in tables
    ]


def model_mocker_factory(
    dataset: Dataset | GraphDataset,
    table_schema: DatasetTableSchema | Table | PhysicalTable,
    base_app_name: str | None = None,
    *,
    layout: Layout | None = None,
) -> type[DynamicModelMocker]:
    """Register a table's Django model and return its Factory Boy mocker class."""
    factory = DjangoModelFactory(
        dataset, base_app_name=base_app_name or "dso_api.dynamic_api", layout=layout
    )
    table = factory.layout.table(
        factory.schema.id, factory.schema.default_version, table_schema.id
    )
    return _mocker(factory, table)


def _mocker(factory: DjangoModelFactory, table: PhysicalTable) -> type[DynamicModelMocker]:
    model = factory.build_model(table)
    meta = type("Meta", (), {"model": model, "database": "default"})
    return type(
        f"{factory.get_model_name(table)}_factory",
        (DynamicModelMocker,),
        {
            **_get_mock_fields(table),
            "Meta": meta,
            "__module__": "schematools.contrib.django.factories",
        },
    )
