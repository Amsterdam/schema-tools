from __future__ import annotations

from types import SimpleNamespace

import pytest

from schematools.contrib.django.auth_backend import ProfileAuthorizationBackend
from schematools.domain.graph import AccessPolicy
from schematools.domain.graph.objects import Dataset, DatasetVersion, Field, Graph, Scope, Table


def _user_with_policy(scopes):
    public = Scope("OPENBAAR")
    restricted = Scope("DATA/READ")
    dataset = Dataset("dataset", scopes=frozenset({public}))
    table = Table("table", dataset=dataset, scopes=frozenset({public}))
    field = Field("field", table=table, scopes=frozenset({restricted}))
    table.fields = (field,)
    dataset.versions = (DatasetVersion("v1", (table,), dataset=dataset),)
    graph = Graph([dataset], scopes=[public, restricted])
    return SimpleNamespace(
        request=SimpleNamespace(access_policy=AccessPolicy(graph, scopes=scopes))
    )


def test_has_perm_uses_access_policy_for_accessible_field():
    backend = ProfileAuthorizationBackend()

    assert backend.has_perm(_user_with_policy(["DATA/READ"]), "dataset:table:field") is True


def test_has_perm_returns_false_for_inaccessible_field():
    backend = ProfileAuthorizationBackend()

    assert backend.has_perm(_user_with_policy([]), "dataset:table:field") is False


def test_has_perm_requires_request_access_policy():
    backend = ProfileAuthorizationBackend()
    user = SimpleNamespace(request=SimpleNamespace())

    with pytest.raises(RuntimeError, match="request.access_policy"):
        backend.has_perm(user, "dataset:table:field")
