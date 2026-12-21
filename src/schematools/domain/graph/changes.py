"""Schema meaning and compatibility comparisons between resolved graphs."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from schematools.domain.graph.objects import Dataset, Field, FieldItems, Graph, Table

TableKey = tuple[str, str, str]


@dataclass(frozen=True)
class TableComparison:
    previous: Table | None
    incoming: Table | None
    breaking: tuple[str, ...]


@dataclass(frozen=True)
class GraphChanges:
    """Hold dataset changes and table comparisons so later planning has the context it needs."""

    datasets: frozenset[str]
    tables: Mapping[TableKey, TableComparison]


def _relation(field: Field) -> tuple | None:
    """Describe what a relation points to, rather than comparing Python object identities."""
    relation = field.relation
    if relation is None:
        return None
    target = relation.target
    return (
        target.dataset.id,
        target.id,
        relation.kind,
        tuple(value.id for value in field.related_fields or ()),
        relation.loose,
    )


def _field_meaning(field: Field) -> tuple:
    """Collect a field's schema details so comparisons don't depend on database layout."""
    return (
        field.id,
        field.type,
        field.format,
        field.required,
        field.shortname,
        field.title,
        field.description,
        field.unit,
        field.unit_type,
        field.multipleof,
        field.enum,
        field.validation,
        field.constraints,
        field.metadata,
        field.items,
        field.crs_override,
        field.provenance,
        field.faker,
        _relation(field),
        frozenset(scope.id for scope in field.scopes),
        frozenset(scope.id for scope in field.filter_scopes),
        tuple(_field_meaning(child) for child in field.subfields),
    )


def _table_meaning(table: Table) -> tuple:
    """Collect a table's schema details so comparisons don't depend on physical storage."""
    temporal = table.temporal
    rla = table.rla
    return (
        table.id,
        str(table.version),
        table.title,
        table.description,
        table.shortname,
        table.status,
        table.crs,
        tuple(table.identifier),
        table.derived_from,
        table.display_field.id if table.display_field else None,
        table.main_geometry_field.id if table.main_geometry_field else None,
        table.main_geometry_explicit,
        (
            temporal.identifier,
            tuple(
                (name, fields.start.id, fields.end.id)
                for name, fields in temporal.dimensions.items()
            ),
        )
        if temporal
        else None,
        (
            tuple(field.id for field in rla.targets),
            rla.source.id,
            {
                value: frozenset(scope.id for scope in scopes)
                for value, scopes in rla.auth_map.items()
            },
        )
        if rla
        else None,
        tuple(
            (
                relation.id,
                relation.related_dataset.id,
                relation.related_table.id,
                relation.related_field.id,
                relation.format,
            )
            for relation in table.additional_relations
        ),
        tuple((value.table.id, value.field.id) for value in table.subresources),
        table.min_zoom,
        table.max_zoom,
        table.schema_metadata,
        table.metadata,
        frozenset(scope.id for scope in table.scopes),
        tuple(_field_meaning(field) for field in table.fields),
    )


def dataset_changed(previous: Dataset | None, incoming: Dataset) -> bool:
    """Check for schema changes regardless of snapshot formatting or current database storage."""
    if previous is None:
        return True

    def meaning(dataset: Dataset) -> tuple:
        """Build a consistent representation so equivalent dataset definitions compare equally."""
        return (
            dataset.id,
            dataset.default_version,
            dataset.title,
            dataset.description,
            dataset.crs,
            dataset.metadata,
            dataset.owner,
            dataset.creator,
            dataset.authorization_grantor,
            dataset.date_created,
            dataset.theme,
            dataset.keywords,
            dataset.contact_point,
            dataset.license,
            dataset.publisher.id if dataset.publisher else None,
            frozenset(scope.id for scope in dataset.scopes),
            tuple(
                (
                    version.id,
                    version.status,
                    version.enable_api,
                    version.enable_geosearch,
                    version.semantic_version,
                    version.is_default,
                    version.end_support_date,
                    version.release_date,
                    tuple(
                        (
                            export.name,
                            export.table_ids,
                            export.filetype,
                            frozenset(scope.id for scope in export.scopes),
                        )
                        for export in version.exports
                    ),
                    version.metadata,
                    tuple(_table_meaning(table) for table in version.tables),
                )
                for version in dataset.versions
            ),
        )

    return meaning(previous) != meaning(incoming)


def _breaking_fields(
    previous: tuple[Field, ...],
    incoming: tuple[Field, ...],
    path: str = "",
) -> list[str]:
    """Find removed or incompatible fields so the planner can explain risky changes."""
    errors = []
    current = {field.id: field for field in incoming}
    for field in previous:
        if field.id == "schema":
            continue
        name = f"{path}.{field.id}" if path else field.id
        updated = current.get(field.id)
        if updated is None:
            errors.append(f"Column {name} would be deleted.")
            continue
        for attribute in ("type", "format", "enum"):
            if getattr(field, attribute) != getattr(updated, attribute):
                errors.append(f"Column {name} would change {attribute}.")
        if _relation(field) != _relation(updated):
            errors.append(f"Column {name} would change relation.")
        if field.is_array:
            errors.extend(_breaking_items(field.items, updated.items, name))
        if field.format != "json":
            errors.extend(_breaking_fields(field.subfields, updated.subfields, name))
    return errors


def _breaking_items(
    previous: FieldItems | None,
    incoming: FieldItems | None,
    path: str,
) -> list[str]:
    """Check array item types too, so breaking changes inside arrays aren't overlooked."""
    if previous is None:
        return []
    if incoming is None:
        return [f"Column {path} would change items."]
    errors = [
        f"Column {path} would change items.{attribute}."
        for attribute in ("type", "format", "enum")
        if getattr(previous, attribute) != getattr(incoming, attribute)
    ]
    return errors + _breaking_items(previous.items, incoming.items, f"{path}.items")


def breaking_changes(previous: Table, incoming: Table) -> tuple[str, ...]:
    """Apply the existing compatibility rules so planning can choose migration or reset."""
    errors = []
    if previous.identifier != incoming.identifier:
        errors.append(
            f"Identifier field would be changed from {previous.identifier} to "
            f"{incoming.identifier}. Changing the table schema identifier is a breaking change."
        )
    required = [field.id for field in previous.fields if field.required]
    updated_required = [field.id for field in incoming.fields if field.required]
    if set(updated_required) - set(required):
        errors.append(
            f"Required fields would be changed from {required} to {updated_required}. "
            "Adding a field to the required fields is a breaking change."
        )
    return tuple(errors + _breaking_fields(previous.fields, incoming.fields))


def compare_graphs(
    previous: Graph | None,
    incoming: Graph,
    selected: Iterable[str],
) -> GraphChanges:
    """Compare selected datasets so unrelated schemas don't become import actions.

    Keep all table versions for changed datasets so planning can coordinate shared tables
    and explain breaking changes.
    """
    changed = frozenset(
        dataset_id
        for dataset_id in selected
        if dataset_changed(
            previous.datasets.get(dataset_id) if previous is not None else None,
            incoming.get_dataset(dataset_id),
        )
    )
    tables = {}
    for dataset_id in changed:
        before = (
            {
                (dataset_id, version.id, table.id): table
                for version in previous.datasets[dataset_id].versions
                for table in version.tables
            }
            if previous is not None and dataset_id in previous.datasets
            else {}
        )
        after = {
            (dataset_id, version.id, table.id): table
            for version in incoming.get_dataset(dataset_id).versions
            for table in version.tables
        }
        for key in before | after:
            old = before.get(key)
            new = after.get(key)
            tables[key] = TableComparison(
                old,
                new,
                breaking_changes(old, new) if old is not None and new is not None else (),
            )
    return GraphChanges(changed, tables)
