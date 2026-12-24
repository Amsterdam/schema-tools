from __future__ import annotations

import logging
import random
from typing import Any

from schematools.contrib.django.factories import DjangoModelFactory, column_attribute
from schematools.contrib.django.models import Dataset, DynamicModel
from schematools.db.layout import PhysicalTable
from schematools.naming import to_snake_case

logger = logging.getLogger(__name__)


def _relation_values(model: type[DynamicModel], name: str, value: DynamicModel) -> dict[str, Any]:
    """Return ORM attribute values linking a row to the supplied target row.

    Resolve composite-key parts through layout paths. Loose relations only copy
    the relation key, without copying separate target-key parts.
    """
    table: PhysicalTable = model._projection
    orm_field = model._meta.get_field(name)
    column = orm_field.projection_column
    relation = next(item for item in table.relationships if item.column == column.name)
    attrs = {orm_field.attname: orm_field.target_field.value_from_object(value)}
    if relation.loose:
        return attrs
    target: PhysicalTable = value._projection
    target_field_ids = {field.id for field in relation.target_fields}
    for path in column.paths:
        if len(path) < 2 or path[-1] not in target_field_ids:
            continue
        source_column = next(
            (candidate for candidate in table.columns if candidate.origin.path == path),
            None,
        )
        if source_column is None:
            continue
        target_column = target.source_column((path[-1],))
        target_field = value._meta.get_field(column_attribute(target, target_column))
        attrs[column_attribute(table, source_column)] = target_field.value_from_object(value)
    return attrs


def _relate_nested_rows(
    factory: DjangoModelFactory, models: dict[str, type[DynamicModel]]
) -> None:
    """Assign each existing nested row a random parent from the default version.

    Update parent-key attributes in bulk. If no parent rows exist, log a warning
    and leave the nested rows unchanged.
    """
    for table in factory.layout.version(
        factory.schema.id, factory.schema.default_version
    ).values():
        if table.origin.purpose != "nested":
            continue
        relation = next((item for item in table.relationships if item.side == "parent"), None)
        if relation is None:
            continue
        model = models[to_snake_case(table.id)]
        parent_model = models[to_snake_case(relation.target.id)]
        targets = list(parent_model._default_manager.all())
        if not targets:
            logger.warning("Skipping relate for %s, reason: no values", parent_model)
            continue
        column = table.column(relation.column)
        name = column_attribute(table, column)
        objects = []
        objects = list(model._default_manager.all())
        for obj in objects:
            attrs = _relation_values(model, name, random.choice(targets))
            for attr, value in attrs.items():
                setattr(obj, attr, value)
        if objects:
            model._default_manager.bulk_update(objects, attrs.keys())


def relate_datasets(*datasets: Dataset) -> None:
    """Link existing mock rows using each dataset's default-version layout.

    Assign random targets to ordinary relations, replace many-to-many through
    rows, and attach existing nested rows to random parents. Resolve ORM
    attributes through layout metadata rather than SQL shortnames.

    Database tables and mock rows must already exist. Disabled datasets,
    unresolved target models, and targets with no rows are skipped with warnings.
    """
    factories = []
    for dataset in datasets:
        if not dataset.enable_db:
            logger.warning("Skipping `%s`, `enable_db` is False", dataset.name)
            continue
        factory = DjangoModelFactory(dataset)
        factory.build_models()
        factory.set_version(factory.schema.default_version)
        factories.append(factory)

    for factory in factories:
        models = {
            cls._meta.model_name: cls
            for cls in factory.models
            if cls._meta.app_label == factory.get_app_label(factory.schema)
        }
        for table in factory.schema.tables:
            model = models[to_snake_case(table.id)]
            for field in table.fields:
                if field.relation is None:
                    continue
                field_name = to_snake_case(field.id)
                orm_field = model._meta.get_field(field_name)
                related_model = orm_field.remote_field.model
                if isinstance(related_model, str):
                    logger.warning(
                        "Model `%s` cannot be resolved, relating will be skipped", related_model
                    )
                    continue
                targets = list(related_model.objects.all())
                if not targets:
                    logger.warning("Skipping relate for %s, reason: no values", related_model)
                    continue
                if field.nm_relation is None:
                    objects = []
                    for obj in model.objects.all():
                        value = random.choice(targets)  # noqa: S311
                        attrs = _relation_values(model, field_name, value)
                        for name, value in attrs.items():
                            setattr(obj, name, value)
                        objects.append(obj)
                    if objects:
                        model.objects.bulk_update(objects, attrs.keys())
                else:
                    through_model = orm_field.remote_field.through
                    source_name, target_name = orm_field.remote_field.through_fields
                    through_model.objects.all().delete()
                    for source in model.objects.all():
                        target = random.choice(targets)  # noqa: S311
                        attrs = _relation_values(through_model, source_name, source)
                        attrs.update(_relation_values(through_model, target_name, target))
                        through_model.objects.create(**attrs)
        _relate_nested_rows(factory, models)
