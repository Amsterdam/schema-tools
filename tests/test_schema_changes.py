from copy import deepcopy

import pytest

from schematools.db.layout import Deployment as LayoutDeployment
from schematools.db.layout import plan_layout
from schematools.db.migration_planning import Deployment, TableOptions, TablePlanner
from schematools.domain.graph.changes import breaking_changes, compare_graphs
from schematools.domain.graph.objects import (
    Dataset,
    DatasetVersion,
    Field,
    FieldItems,
    Graph,
    Table,
    TableStatus,
)


def _graph(status=TableStatus.stable):
    dataset = Dataset("city")
    table = Table("items", dataset=dataset, status=status)
    key = Field("id", table=table, required=True)
    value = Field("value", table=table)
    table.fields = (key, value)
    table.identifier_fields = (key,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    return Graph([dataset])


def _plan(previous, incoming, *, migrate=True, create=True, selected=("city",)):
    planner = TablePlanner(
        plan_layout(previous) if previous is not None else None,
        TableOptions(migrate=migrate, create=create),
    )
    return planner.plan(
        plan_layout(incoming),
        compare_graphs(previous, incoming, selected),
        {dataset_id: Deployment() for dataset_id in selected},
    )


def _copy(graph):
    return Graph(deepcopy(list(graph.datasets.values())))


def test_graph_comparison_reports_compatibility_only_for_selected_changed_datasets():
    previous = _graph()
    incoming = _copy(previous)
    original = previous.get_dataset("city").tables[0]
    updated = incoming.get_dataset("city").tables[0]
    updated.fields = updated.fields[:1]
    reference = Dataset("reference")
    incoming = Graph([incoming.get_dataset("city"), reference])

    comparison = compare_graphs(previous, incoming, ["city"])

    assert comparison.datasets == frozenset({"city"})
    assert set(comparison.tables) == {("city", "v1", "items")}
    table = comparison.tables[("city", "v1", "items")]
    assert table.previous is original
    assert table.incoming is updated
    assert table.breaking == ("Column value would be deleted.",)


@pytest.mark.parametrize("has_previous", [False, True])
def test_graph_comparison_reports_added_and_removed_version_bindings(has_previous):
    previous = _graph() if has_previous else None
    incoming = _graph()
    incoming.get_dataset("city").versions[0].id = "v2"
    incoming.get_dataset("city").default_version_id = "v2"

    comparison = compare_graphs(previous, incoming, ["city"])

    assert comparison.datasets == frozenset({"city"})
    added = comparison.tables[("city", "v2", "items")]
    assert added.previous is None
    assert added.incoming is incoming.get_dataset("city").tables[0]
    assert not added.breaking
    if previous is not None:
        removed = comparison.tables[("city", "v1", "items")]
        assert removed.previous is previous.get_dataset("city").tables[0]
        assert removed.incoming is None
        assert not removed.breaking
        assert len(comparison.tables) == 2
    else:
        assert len(comparison.tables) == 1


def test_graph_comparison_ignores_unchanged_datasets_but_keeps_changed_dataset_context():
    previous = _graph()
    incoming = _copy(previous)

    comparison = compare_graphs(previous, incoming, ["city"])

    assert not comparison.datasets
    assert not comparison.tables

    incoming.get_dataset("city").title = "Updated title"
    comparison = compare_graphs(previous, incoming, ["city"])

    assert comparison.datasets == frozenset({"city"})
    table = comparison.tables[("city", "v1", "items")]
    assert table.previous is previous.get_dataset("city").tables[0]
    assert table.incoming is incoming.get_dataset("city").tables[0]
    assert not table.breaking


@pytest.mark.parametrize(
    ("previous_status", "incoming_status", "migrate", "create", "expected"),
    [
        (TableStatus.under_development, TableStatus.stable, True, True, "reset"),
        (TableStatus.stable, TableStatus.under_development, True, True, "migrate"),
        (TableStatus.under_development, TableStatus.stable, True, False, "skip"),
        (TableStatus.under_development, TableStatus.stable, False, True, "skip"),
    ],
)
def test_policy_uses_previous_table_status_and_explicit_options(
    previous_status,
    incoming_status,
    migrate,
    create,
    expected,
):
    previous = _graph(previous_status)
    incoming = _copy(previous)
    table = incoming.get_dataset("city").tables[0]
    table.status = incoming_status
    table.fields = table.fields[:1]

    plan = _plan(previous, incoming, migrate=migrate, create=create)

    assert [change.action for change in plan.changes] == [expected]
    assert len(plan.creations) == int(create)
    if migrate and previous_status is TableStatus.under_development:
        assert "Column value would be deleted." in plan.changes[0].reasons
    if expected == "skip" and not create:
        assert "Not dropping table" in plan.changes[0].reasons[-1]


def test_unchanged_imports_are_not_database_convergence_and_context_is_not_scope():
    previous = _graph()
    incoming = _copy(previous)
    reference = Dataset("reference")
    table = Table("onlyContext", dataset=reference)
    key = Field("id", table=table)
    table.fields = table.identifier_fields = (key,)
    reference.versions = (DatasetVersion("v1", (table,), dataset=reference),)
    incoming = Graph([incoming.get_dataset("city"), reference])
    assert not _plan(previous, incoming).changes
    assert not _plan(previous, incoming).creations

    selected = incoming.get_dataset("city").tables[0]
    selected.fields += (Field("extra", table=selected),)
    plan = _plan(previous, incoming)
    assert [change.action for change in plan.changes] == ["migrate"]
    assert [creation.binding for creation in plan.creations] == [("city", "v1", "items")]


def test_shared_physical_table_is_planned_once_with_every_version_origin():
    previous = _graph()
    dataset = previous.get_dataset("city")
    dataset.versions += (DatasetVersion("v2", dataset.tables, dataset=dataset),)
    incoming = _copy(previous)
    table = incoming.get_dataset("city").tables[0]
    table.fields += (Field("extra", table=table),)

    plan = _plan(previous, incoming)

    assert len(plan.changes) == len(plan.creations) == 1
    assert plan.changes[0].origins == (("city", "v1", "items"), ("city", "v2", "items"))
    assert plan.creations[0].origins == plan.changes[0].origins


def test_distinct_source_targets_cannot_be_claimed_twice_during_construction():
    graph = _graph()
    planner = TablePlanner(None, TableOptions(create=True))
    planner.plan(
        plan_layout(graph),
        compare_graphs(None, graph, ["city"]),
        {"city": Deployment()},
    )
    other = _graph().get_dataset("city")
    other.id = "other"
    other_graph = Graph([other])
    layout = plan_layout(
        other_graph,
        LayoutDeployment(table_names={("other", "v1", "items"): "city_items_v1"}),
    )

    with pytest.raises(ValueError, match=r"public.city_items_v1.*city.*other"):
        planner.plan(
            layout,
            compare_graphs(None, other_graph, ["other"]),
            {"other": Deployment()},
        )


def test_compatibility_covers_identifiers_requiredness_and_nested_array_items():
    previous = _graph()
    table = previous.get_dataset("city").tables[0]
    array = Field("details", table=table, type="array", items=FieldItems(type="object"))
    array.subfields = (Field("number", table=table, parent_field=array, type="integer"),)
    table.fields += (array,)
    incoming = _copy(previous)
    updated = incoming.get_dataset("city").tables[0]
    updated.identifier_fields = (updated.fields[1],)
    updated.fields[1].required = True
    updated.fields[2].subfields[0].type = "string"

    reasons = breaking_changes(table, updated)

    assert any("Identifier field would be changed" in reason for reason in reasons)
    assert any("Required fields would be changed" in reason for reason in reasons)
    assert "Column details.number would change type." in reasons


def test_removed_table_or_version_never_plans_a_drop():
    previous = _graph(TableStatus.under_development)
    incoming = _copy(previous)
    incoming.get_dataset("city").versions[0].tables = ()

    plan = _plan(previous, incoming)

    assert [change.action for change in plan.changes] == ["skip"]
    assert not plan.creations


def test_removed_version_does_not_veto_migration_of_surviving_shared_table():
    previous = _graph()
    dataset = previous.get_dataset("city")
    dataset.versions += (DatasetVersion("v2", dataset.tables, dataset=dataset),)
    incoming = _copy(previous)
    updated = incoming.get_dataset("city")
    updated.versions = updated.versions[1:]
    updated.default_version_id = "v2"
    table = updated.versions[0].tables[0]
    table.fields += (Field("extra", table=table),)

    plan = _plan(previous, incoming)

    assert [change.action for change in plan.changes] == ["migrate"]
    assert plan.changes[0].before == (("city", "v2", "items"),)
    assert plan.changes[0].origins == (("city", "v1", "items"), ("city", "v2", "items"))
