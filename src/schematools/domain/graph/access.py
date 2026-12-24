"""Request access policy for canonical graph objects."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from schematools.domain.graph.objects import (
    Dataset,
    Field,
    Graph,
    Permission,
    PermissionLevel,
    ProfileDataset,
    ProfileTable,
    Scope,
    Table,
)

PUBLIC_SCOPE = "OPENBAAR"
RLA_SCOPE = "FEATURE/RLA"


def _none_permission() -> Permission:
    return Permission(PermissionLevel.NONE)


@dataclass(frozen=True, slots=True, init=False)
class AccessPolicy:
    """Evaluate permissions for one set of request facts against a graph.

    Construct a new policy when the request scopes or effective filter identifiers
    change. The graph and its nodes are only read, and decisions are not cached.

    Request adapters supply scope IDs (or Scope objects) and the identifiers of
    effective filters: non-empty query filters and implicit detail-route filters.
    OPENBAAR is always included. Filter identifiers match exactly; for example,
    "postcode[like]" does not satisfy a mandatory "postcode" filter.

    Usage with an already loaded graph and nodes resolved from that graph::

        dataset = graph.get_dataset(dataset_id)
        table = dataset.get_table_by_id(table_id)
        field = table.get_field_by_id(field_id)
        policy = AccessPolicy(
            graph,
            scopes=request_scopes,
            effective_filters={"postcode"},
        )

        if policy.has_table_access(table):
            permission = policy.has_field_access(field)
            if permission:
                # Apply permission.level when exposing the field.
                ...

        may_filter = bool(policy.has_field_filter_access(field))

    Permission-returning methods are truthy when access is allowed. Inspect the
    returned permission level for restrictions rather than treating every grant
    as unrestricted read access.
    """

    graph: Graph
    scopes: frozenset[str]
    effective_filters: frozenset[str]

    def __init__(
        self,
        graph: Graph,
        scopes: Iterable[Scope | str],
        effective_filters: Iterable[str] = (),
    ) -> None:
        object.__setattr__(self, "graph", graph)
        object.__setattr__(
            self,
            "scopes",
            frozenset(scope.id if isinstance(scope, Scope) else scope for scope in scopes)
            | {PUBLIC_SCOPE},
        )
        object.__setattr__(self, "effective_filters", frozenset(effective_filters))

    def has_dataset_access(self, dataset: Dataset) -> Permission:
        """Return the dataset authorization or strongest applicable profile permission."""
        auth_permission = self._authorization_permission(dataset.scopes, "dataset.auth")
        if auth_permission:
            return auth_permission
        return max(
            (
                profile_dataset.permissions
                for profile_dataset in self.get_active_profile_datasets(dataset.id)
            ),
            default=_none_permission(),
        )

    def has_table_access(self, table: Table) -> Permission:
        """Return the table authorization or strongest applicable profile permission."""
        if self._has_any_scope(table.dataset.scopes) and self._has_any_scope(table.scopes):
            source = "table.auth" if table.scopes else "dataset.auth"
            return Permission(PermissionLevel.highest, source=source)

        max_permission = _none_permission()
        for profile_dataset in self.get_active_profile_datasets(table.dataset.id):
            if max_permission.level is PermissionLevel.highest:
                break
            profile_table = profile_dataset.tables.get(table.id)
            if profile_table is None:
                max_permission = max(max_permission, profile_dataset.permissions)
            elif self.may_include_profile_table(profile_table):
                max_permission = max(max_permission, profile_table.permissions)
        return max_permission

    def has_table_fields_access(self, table: Table) -> bool:
        """Return whether every field in a table is readable."""
        return all(self.has_field_access(field) for field in table.fields)

    def has_field_access(self, field: Field) -> Permission:
        """Return the field authorization or strongest applicable profile permission."""
        auth_field = field.parent_field or field
        if (
            self._has_any_scope(auth_field.scopes)
            and self._has_any_scope(field.table.scopes)
            and self._has_any_scope(field.table.dataset.scopes)
        ):
            source = (
                "field.auth"
                if auth_field.scopes
                else ("table.auth" if field.table.scopes else "dataset.auth")
            )
            return Permission(PermissionLevel.highest, source=source)

        max_permission = _none_permission()
        for profile_dataset in self.get_active_profile_datasets(field.table.dataset.id):
            if max_permission.level is PermissionLevel.highest:
                break
            profile_table = profile_dataset.tables.get(field.table.id)
            if profile_table is None:
                max_permission = max(max_permission, profile_dataset.permissions)
                continue
            if not self.may_include_profile_table(profile_table):
                continue

            field_permission = profile_table.field_permissions.get(field)
            if field_permission is not None:
                max_permission = max(max_permission, field_permission)
            elif profile_table.permissions and (
                profile_table.permissions.level > PermissionLevel.SUBOBJECTS_ONLY
            ):
                max_permission = max(max_permission, profile_table.permissions)
        return max_permission

    def has_field_filter_access(self, field: Field) -> Permission:
        """Return permission to filter by a readable field."""
        filter_field = field.parent_field or field
        if not self._has_any_scope(filter_field.filter_scopes):
            return _none_permission()
        if not self.has_field_access(field):
            return _none_permission()
        return Permission(PermissionLevel.highest, source="field.filter_auth")

    def get_active_profile_datasets(self, dataset_id: str) -> list[ProfileDataset]:
        """Return profile dataset rules whose profile scopes are all present."""
        return [
            profile_dataset
            for profile in self.graph.profiles.values()
            if self._has_all_scopes(profile.scopes)
            and (profile_dataset := profile.datasets.get(dataset_id)) is not None
        ]

    def get_active_profile_tables(self, dataset_id: str, table_id: str) -> list[ProfileTable]:
        """Return applicable profile table rules for a dataset and table."""
        return [
            profile_table
            for profile_dataset in self.get_active_profile_datasets(dataset_id)
            if (profile_table := profile_dataset.tables.get(table_id)) is not None
            and self.may_include_profile_table(profile_table)
        ]

    def may_include_profile_table(self, profile_table: ProfileTable) -> bool:
        """Whether at least one mandatory filter set exactly matches the request."""
        return not profile_table.mandatory_filtersets or any(
            all(filter_name in self.effective_filters for filter_name in filterset)
            for filterset in profile_table.mandatory_filtersets
        )

    def _has_any_scope(self, required_scopes: Iterable[Scope]) -> bool:
        return any(scope.id in self.scopes for scope in required_scopes)

    def _has_all_scopes(self, required_scopes: Iterable[Scope]) -> bool:
        return all(scope.id in self.scopes for scope in required_scopes)

    def _authorization_permission(
        self, required_scopes: Iterable[Scope], source: str
    ) -> Permission:
        if self._has_any_scope(required_scopes):
            return Permission(PermissionLevel.highest, source=source)
        return _none_permission()
