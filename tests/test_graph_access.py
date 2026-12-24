import pytest

from schematools.domain.graph import AccessPolicy
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    Graph,
    Permission,
    PermissionLevel,
    Profile,
    ProfileDataset,
    ProfileTable,
    Scope,
    Table,
)
from schematools.types import SemVer


def _graph_with_profile():
    dataset_scope = Scope("DATASET/READ")
    dataset_alternative_scope = Scope("DATASET/ALTERNATIVE")
    table_scope = Scope("TABLE/READ")
    field_scope = Scope("FIELD/READ")
    profile_scope = Scope("PROFILE/VIEW")
    profile_scope_extra = Scope("PROFILE/EXTRA")
    public_scope = Scope("OPENBAAR")
    dataset = Dataset(
        "roads",
        scopes=frozenset({dataset_scope, dataset_alternative_scope}),
    )
    table = Table("routes", dataset=dataset, scopes=frozenset({table_scope}))
    identifier = Field("id", table=table, scopes=frozenset({field_scope}))
    address = Field(
        "address",
        table=table,
        scopes=frozenset({field_scope}),
        filter_scopes=frozenset({profile_scope}),
    )
    postcode = Field(
        "postcode",
        table=table,
        parent_field=address,
        scopes=frozenset({public_scope}),
        filter_scopes=frozenset({public_scope}),
    )
    address.subfields = (postcode,)
    public_field = Field("public", table=table, scopes=frozenset({public_scope}))
    table.fields = (identifier, address, public_field)
    table.identifier_fields = (identifier,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)

    profile = Profile("view", scopes=frozenset({profile_scope, profile_scope_extra}))
    profile_dataset = ProfileDataset(
        dataset,
        Permission(PermissionLevel.NONE),
        profile=profile,
    )
    profile_table = ProfileTable(
        table,
        Permission(PermissionLevel.READ, source="profile.table"),
        field_permissions={
            postcode: Permission(PermissionLevel.ENCODED, source="profile.field")
        },
        mandatory_filtersets=(("postcode", "lastname"), ("identifier",)),
        dataset=profile_dataset,
    )
    profile_dataset.tables = {table.id: profile_table}
    profile.datasets = {dataset.id: profile_dataset}
    graph = Graph(
        [dataset],
        scopes=[
            dataset_scope,
            dataset_alternative_scope,
            table_scope,
            field_scope,
            profile_scope,
            profile_scope_extra,
            public_scope,
        ],
        profiles=[profile],
    )
    return graph, dataset, table, identifier, postcode


def test_auth_checks_scope_hierarchy_and_preserves_permission_sources():
    graph, dataset, table, identifier, _postcode = _graph_with_profile()
    policy = AccessPolicy(
        graph,
        ["DATASET/READ", "TABLE/READ", "FIELD/READ"],
    )

    assert policy.has_dataset_access(dataset) == Permission(
        PermissionLevel.READ, source="dataset.auth"
    )
    assert AccessPolicy(graph, ["DATASET/ALTERNATIVE"]).has_dataset_access(dataset) == Permission(
        PermissionLevel.READ, source="dataset.auth"
    )
    assert policy.has_table_access(table) == Permission(PermissionLevel.READ, source="table.auth")
    assert policy.has_field_access(identifier) == Permission(
        PermissionLevel.READ, source="field.auth"
    )
    assert policy.has_field_access(_postcode) == Permission(
        PermissionLevel.READ, source="field.auth"
    )
    assert policy.has_field_access(table.fields[2]) == Permission(
        PermissionLevel.READ, source="field.auth"
    )
    assert not AccessPolicy(graph, ["DATASET/READ", "TABLE/READ"]).has_field_access(identifier)
    assert not AccessPolicy(graph, ["DATASET/READ", "TABLE/READ"]).has_table_fields_access(table)
    assert not AccessPolicy(graph, ["DATASET/READ", "TABLE/READ"]).has_field_access(_postcode)
    assert policy.has_table_fields_access(table)


def test_nested_field_access_requires_all_ancestor_authorization_scopes():
    public = Scope("OPENBAAR")
    restricted = Scope("RESTRICTED")
    dataset = Dataset("nested", scopes=frozenset({public}))
    table = Table("items", dataset=dataset, scopes=frozenset({public}))
    items = Field(
        "items",
        table=table,
        scopes=frozenset({restricted}),
        type="object",
    )
    address = Field(
        "address",
        table=table,
        parent_field=items,
        scopes=frozenset({public}),
        type="object",
    )
    street = Field(
        "street",
        table=table,
        parent_field=address,
        scopes=frozenset({public}),
    )
    items.subfields = (address,)
    address.subfields = (street,)
    table.fields = (items,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    graph = Graph([dataset], scopes=[public, restricted])

    assert not AccessPolicy(graph, ["OPENBAAR"]).has_field_access(street)
    assert AccessPolicy(graph, ["OPENBAAR", "RESTRICTED"]).has_field_access(street)


def test_nested_field_filter_access_requires_root_filter_scope():
    public = Scope("OPENBAAR")
    restricted = Scope("RESTRICTED")
    dataset = Dataset("nested", scopes=frozenset({public}))
    table = Table("items", dataset=dataset, scopes=frozenset({public}))
    items = Field(
        "items",
        table=table,
        scopes=frozenset({public}),
        filter_scopes=frozenset({restricted}),
        type="object",
    )
    address = Field(
        "address",
        table=table,
        parent_field=items,
        scopes=frozenset({public}),
        filter_scopes=frozenset({public}),
        type="object",
    )
    street = Field(
        "street",
        table=table,
        parent_field=address,
        scopes=frozenset({public}),
        filter_scopes=frozenset({public}),
    )
    items.subfields = (address,)
    address.subfields = (street,)
    table.fields = (items,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    graph = Graph([dataset], scopes=[public, restricted])

    assert not AccessPolicy(graph, ["OPENBAAR"]).has_field_filter_access(street)
    assert AccessPolicy(graph, ["OPENBAAR", "RESTRICTED"]).has_field_filter_access(street)


def test_profile_requires_all_scopes_and_exact_effective_filters():
    graph, _dataset, table, identifier, postcode = _graph_with_profile()
    scopes = ["PROFILE/VIEW", "PROFILE/EXTRA"]

    missing_profile_scope = AccessPolicy(graph, ["PROFILE/VIEW"], ["postcode", "lastname"])
    assert missing_profile_scope.get_active_profile_datasets("roads") == []
    assert missing_profile_scope.get_active_profile_tables("roads", "routes") == []
    assert not missing_profile_scope.has_table_access(table)

    missing_filter = AccessPolicy(graph, scopes, ["postcode"])
    assert missing_filter.get_active_profile_tables("roads", "routes") == []
    assert not missing_filter.has_table_access(table)

    operator_filter = AccessPolicy(graph, scopes, ["postcode[like]", "lastname"])
    assert operator_filter.get_active_profile_tables("roads", "routes") == []
    assert not operator_filter.has_table_access(table)

    alternative_filter = AccessPolicy(graph, scopes, ["identifier"])
    assert alternative_filter.get_active_profile_tables("roads", "routes")

    matching_filters = AccessPolicy(graph, scopes, ["postcode", "lastname"])
    assert matching_filters.get_active_profile_tables("roads", "routes")
    assert matching_filters.has_table_access(table) == Permission(
        PermissionLevel.READ, source="profile.table"
    )
    assert matching_filters.has_field_access(postcode) == Permission(
        PermissionLevel.ENCODED, source="profile.field"
    )
    assert matching_filters.has_field_access(identifier) == Permission(
        PermissionLevel.READ, source="profile.table"
    )


def test_filter_access_and_decisions_are_local_to_each_policy_context():
    graph, dataset, table, _identifier, postcode = _graph_with_profile()
    scopes = ["PROFILE/VIEW", "PROFILE/EXTRA"]
    blocked = AccessPolicy(graph, scopes, ["postcode[like]", "lastname"])
    allowed = AccessPolicy(graph, scopes, ["postcode", "lastname"])
    original_table_fields = table.fields
    original_profile_tables = graph.profiles["view"].datasets["roads"].tables

    assert not blocked.has_field_filter_access(postcode)
    assert allowed.has_field_filter_access(postcode) == Permission(
        PermissionLevel.READ, source="field.filter_auth"
    )
    assert not blocked.has_field_access(postcode)
    assert graph.get_dataset("roads") is dataset
    assert table.fields is original_table_fields
    assert graph.profiles["view"].datasets["roads"].tables is original_profile_tables


def test_profiles_combine_using_field_keyed_permissions():
    graph, dataset, table, _identifier, postcode = _graph_with_profile()
    extra_scope = Scope("PROFILE/SECOND")
    extra_profile = Profile("view_full", scopes=frozenset({extra_scope}))
    extra_dataset = ProfileDataset(dataset, profile=extra_profile)
    extra_table = ProfileTable(
        table,
        Permission(PermissionLevel.READ, source="profile.table.full"),
        field_permissions={
            postcode: Permission(PermissionLevel.READ, source="profile.field.full")
        },
        dataset=extra_dataset,
    )
    extra_dataset.tables = {table.id: extra_table}
    extra_profile.datasets = {dataset.id: extra_dataset}
    graph = Graph(
        [dataset],
        scopes=[*graph.scopes.values(), extra_scope],
        profiles=[*graph.profiles.values(), extra_profile],
    )

    policy = AccessPolicy(
        graph,
        ["PROFILE/VIEW", "PROFILE/EXTRA", "PROFILE/SECOND"],
        ["postcode", "lastname"],
    )

    assert len(policy.get_active_profile_datasets("roads")) == 2
    assert policy.has_field_access(postcode) == Permission(
        PermissionLevel.READ, source="profile.field.full"
    )


@pytest.mark.parametrize("combine_profiles", [False, True])
def test_field_only_profiles_deny_unlisted_fields(combine_profiles):
    graph, dataset, table, identifier, postcode = _graph_with_profile()
    profile_dataset = graph.profiles["view"].datasets[dataset.id]
    profile_table = profile_dataset.tables[table.id]
    profile_table.permissions = Permission(PermissionLevel.SUBOBJECTS_ONLY)
    profile_table.mandatory_filtersets = ()
    profile_table.field_permissions = {
        identifier: Permission(PermissionLevel.ENCODED),
        postcode: Permission(PermissionLevel.ENCODED),
    }
    extra_scope = Scope("PROFILE/SECOND")
    extra_profile = Profile("read_id", scopes=frozenset({extra_scope}))
    extra_dataset = ProfileDataset(dataset, profile=extra_profile)
    extra_dataset.tables = {
        table.id: ProfileTable(
            table,
            Permission(PermissionLevel.SUBOBJECTS_ONLY),
            field_permissions={identifier: Permission(PermissionLevel.READ)},
            dataset=extra_dataset,
        )
    }
    extra_profile.datasets = {dataset.id: extra_dataset}
    graph = Graph(
        [dataset],
        scopes=[*graph.scopes.values(), extra_scope],
        profiles=[*graph.profiles.values(), extra_profile],
    )
    scopes = ["PROFILE/VIEW", "PROFILE/EXTRA"]
    if combine_profiles:
        scopes.append(extra_scope.id)
    policy = AccessPolicy(graph, scopes)

    assert len(policy.get_active_profile_datasets(dataset.id)) == (2 if combine_profiles else 1)
    assert policy.get_active_profile_datasets("unrelated") == []
    assert policy.get_active_profile_tables(dataset.id, table.id)
    assert policy.has_field_access(identifier) == Permission(
        PermissionLevel.READ if combine_profiles else PermissionLevel.ENCODED
    )
    assert policy.has_field_access(postcode) == Permission(PermissionLevel.ENCODED)
    assert not policy.has_field_access(table.fields[2])
    assert not policy.has_table_fields_access(table)


def test_direct_authorization_overrides_restricted_profile_permissions():
    graph, _dataset, table, _identifier, postcode = _graph_with_profile()
    profile_scopes = ["PROFILE/VIEW", "PROFILE/EXTRA"]
    filters = ["postcode", "lastname"]
    assert AccessPolicy(graph, profile_scopes, filters).has_field_access(postcode) == Permission(
        PermissionLevel.ENCODED, source="profile.field"
    )

    policy = AccessPolicy(
        graph,
        [*profile_scopes, "DATASET/READ", "TABLE/READ", "FIELD/READ"],
        filters,
    )

    for field in (*table.fields, postcode):
        assert policy.has_field_access(field) == Permission(
            PermissionLevel.READ, source="field.auth"
        )


def test_profile_field_permission_matches_equivalent_fields_across_versions():
    dataset = Dataset("roads", default_version_id="v1")
    tables = []
    fields = []
    for table_version in ("1.0.0", "2.0.0"):
        table = Table("routes", dataset=dataset, version=SemVer(table_version))
        identifier = Field("id", table=table)
        address = Field("address", table=table)
        table.fields = (identifier, address)
        table.identifier_fields = (identifier,)
        tables.append(table)
        fields.append(address)
    dataset.versions = tuple(
        DatasetVersion(version_id, (table,), dataset=dataset)
        for version_id, table in zip(("v1", "v2"), tables, strict=True)
    )

    profile_scope = Scope("PROFILE/VIEW")
    profile = Profile("view", scopes=frozenset({profile_scope}))
    profile_dataset = ProfileDataset(dataset, profile=profile)
    profile_table = ProfileTable(
        tables[0],
        Permission(PermissionLevel.READ),
        field_permissions={fields[0]: Permission(PermissionLevel.ENCODED)},
        dataset=profile_dataset,
    )
    profile_dataset.tables = {tables[0].id: profile_table}
    profile.datasets = {dataset.id: profile_dataset}
    graph = Graph([dataset], scopes=[profile_scope], profiles=[profile])
    policy = AccessPolicy(graph, ["PROFILE/VIEW"])

    assert policy.has_field_access(fields[0]) == Permission(PermissionLevel.ENCODED)
    assert policy.has_field_access(fields[1]) == Permission(PermissionLevel.ENCODED)
