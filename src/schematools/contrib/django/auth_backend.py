from __future__ import annotations

from django.contrib.auth.backends import BaseBackend

from schematools.domain.graph import AccessPolicy


class ProfileAuthorizationBackend(BaseBackend):
    """
    A Django backend that's used in ``AUTHENTICATION_BACKENDS``.

    The request adapter must attach a prebuilt ``AccessPolicy`` as
    ``request.access_policy``. This backend resolves the canonical graph field
    and delegates the decision to that policy.
    """

    def has_perm(self, user_obj, perm, obj=None):
        """Check if user has permission."""
        request = user_obj.request
        dataset_id, table_id, field_id = perm.split(":")
        policy = getattr(request, "access_policy", None)
        if not isinstance(policy, AccessPolicy):
            raise RuntimeError(
                "request.access_policy must be provided by the request adapter."
            )

        dataset = policy.graph.get_dataset(dataset_id)
        table = dataset.get_table_by_id(table_id)
        field = table.get_field_by_id(field_id)
        return bool(policy.has_field_access(field))
