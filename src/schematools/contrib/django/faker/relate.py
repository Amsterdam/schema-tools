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
    table: PhysicalTable = model._projection
    orm_field = model._meta.get_field(name)
    column = orm_field.projection_column
    relation = next(item for item in table.relationships if item.column == column.name)
    attrs = {orm_field.attname: orm_field.target_field.value_from_object(value)}
    if relation.loose:
        return attrs
    target: PhysicalTable = value._projection
    for key in relation.target_fields:
        path = (*column.origin.path, key.id)
        for part in table.columns:
            if part.origin.path == path:
                target_column = target.source_column((key.id,))
                target_field = value._meta.get_field(column_attribute(target, target_column))
                attrs[column_attribute(table, part)] = target_field.value_from_object(value)
    return attrs


def relate_datasets(*datasets: Dataset) -> None:
    """Relate mock rows through resolved ORM attributes, never SQL shortnames."""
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
