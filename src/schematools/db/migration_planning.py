"""Plan schema migrations, table resets and creation from graph comparisons and layouts."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

from schematools.db.layout import Layout, PhysicalTable
from schematools.domain.graph.changes import GraphChanges
from schematools.domain.graph.objects import TableStatus

Binding = tuple[str, str, str]
Target = tuple[str, str]
Action = Literal["migrate", "reset", "skip"]


@dataclass(frozen=True)
class TableOptions:
    migrate: bool = True
    create: bool = False
    table_id: str | None = None


@dataclass(frozen=True)
class Deployment:
    enable_db: bool = True


@dataclass(frozen=True)
class TableChange:
    action: Action
    before: tuple[Binding, ...]
    after: tuple[Binding, ...]
    origins: tuple[Binding, ...]
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class TableCreation:
    binding: Binding
    origins: tuple[Binding, ...]
    deployment: Deployment


@dataclass(frozen=True)
class TablePlan:
    previous: Layout | None
    incoming: Layout
    changes: tuple[TableChange, ...]
    creations: tuple[TableCreation, ...]


def _family(layout: Layout, roots: Iterable[Binding]) -> tuple[Binding, ...]:
    """Find nested and through tables tied to each root so resets include them too."""
    result = {}
    for root in roots:
        table = layout.origin(*root).table
        for projection, physical in layout.version(*root[:2]).items():
            binding = (*root[:2], projection)
            origin = layout.origin(*binding)
            if origin.table is table:
                result.setdefault((physical.schema, physical.name), binding)
    return tuple(result.values())


def _table_change(
    previous: Layout,
    incoming: Layout,
    physical: PhysicalTable,
    comparison: GraphChanges,
    options: TableOptions,
) -> TableChange:
    """Choose migrate, reset or skip from the old status and options to avoid data loss."""
    origins = tuple(
        binding
        for binding, target in previous.bindings.items()
        if target is physical and binding[0] in comparison.datasets
    )
    surviving = tuple(
        binding for binding in origins if comparison.tables[binding].incoming is not None
    )
    retained = tuple(
        binding
        for binding in surviving
        if (
            previous.table(*binding).schema,
            previous.table(*binding).name,
        )
        == (
            incoming.table(*binding).schema,
            incoming.table(*binding).name,
        )
    )
    if retained and len(retained) < len(surviving):
        # Ensure that when a version has a new major table version, we retain the old physical
        # table.

        # I.e, with dataset v2 being under_development:
        # Current: dataset v1 -> table/v1, dataset v2 -> table/v1
        # Next: dataset v1 -> table/v1, dataset v2 -> table/v2

        # We must make sure the old physical table/v1 is retained, and table/v2 is created.
        surviving = retained
    roots = surviving or origins
    binding = max(roots, key=lambda key: previous.origin(*key).table.version)
    table = comparison.tables[binding]
    reasons = tuple(
        f"Table/version {key!r} deleted, skipping..."
        for key in origins
        if comparison.tables[key].incoming is None
    )
    action: Action = "skip"
    if surviving:
        if not options.migrate:
            reasons += ("Table migrations disabled.",)
        elif (
            table.breaking
            and previous.origin(*binding).table.status is TableStatus.under_development
        ):
            action = "reset" if options.create else "skip"
            reasons += table.breaking
            if not options.create:
                reasons += ("Not dropping table, as create_tables is set to false.",)
        else:
            action = "migrate"
            reasons += (
                "Previous table status does not select reset."
                if table.breaking
                else "Schema changes allow table migration.",
            )
    return TableChange(
        action,
        _family(previous, roots),
        _family(incoming, surviving),
        origins,
        reasons,
    )


class TablePlanner:
    """Plan table changes and find conflicting targets before any database writes."""

    def __init__(self, previous: Layout | None, options: TableOptions):
        """Track targets across imports so separate repositories can't claim the same table."""
        self.previous = previous
        self.options = options
        self._targets: dict[Target, TableChange | TableCreation] = {}

    def plan(
        self,
        incoming: Layout,
        comparison: GraphChanges,
        deployments: Mapping[str, Deployment],
    ) -> TablePlan:
        """Plan only selected datasets so reference schemas aren't written to the database."""
        changes = []
        if self.previous is not None:
            for physical in self.previous.tables:
                origin = physical.origin
                if (
                    origin.purpose != "authored"
                    or origin.table.derived_from
                    or origin.table.dataset.id not in comparison.datasets
                    or (self.options.table_id and self.options.table_id != origin.table.id)
                ):
                    continue
                change = _table_change(self.previous, incoming, physical, comparison, self.options)
                if change.action != "skip":
                    for layout, bindings in (
                        (self.previous, change.before),
                        (incoming, change.after),
                    ):
                        for binding in bindings:
                            self._claim(layout, binding, change)
                changes.append(change)
        creations = []
        if self.options.create:
            for physical in incoming.tables:
                origins = tuple(
                    key
                    for key, target in incoming.bindings.items()
                    if target is physical and key[0] in comparison.datasets
                )
                if origins:
                    binding = incoming.representative(physical)
                    creation = TableCreation(binding, origins, deployments[binding[0]])
                    self._claim(incoming, binding, creation)
                    creations.append(creation)
        return TablePlan(self.previous, incoming, tuple(changes), tuple(creations))

    def _claim(
        self, layout: Layout, binding: Binding, action: TableChange | TableCreation
    ) -> None:
        """Reject conflicting actions early, but allow a table to be migrated and then created."""
        physical = layout.table(*binding)
        target = (physical.schema, physical.name)
        existing = self._targets.get(target)
        if (
            existing is not None
            and existing is not action
            and not (
                isinstance(existing, TableChange)
                and isinstance(action, TableCreation)
                and set(action.origins).intersection(existing.after)
            )
        ):
            raise ValueError(
                f"Conflicting actions for {target[0]}.{target[1]}: "
                f"{existing.origins!r} and {action.origins!r}."
            )
        self._targets[target] = action
