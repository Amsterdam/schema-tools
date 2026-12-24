from __future__ import annotations

from pathlib import Path
from urllib.parse import urlparse

from django.conf import settings
from django.core.management import BaseCommand

from schematools.contrib.django.metadata import import_graph


class Command(BaseCommand):
    help = """Import Amsterdam schema files.

    import_schemas imports all schemas from $SCHEMA_URL,
    unless a local schema repository directory is given as a positional argument.
    """
    requires_system_checks = []

    def add_arguments(self, parser):
        parser.add_argument(
            "schema",
            nargs="?",
            help="Local schema repository directory containing a datasets directory",
        )
        parser.add_argument(
            "--schema-url",
            default=settings.SCHEMA_URL,
            help=f"Schema URL (default: {settings.SCHEMA_URL})",
        )
        parser.add_argument("--create-tables", dest="create_tables", action="store_true")
        parser.add_argument("--create-views", dest="create_views", action="store_true")
        parser.add_argument("--no-create-tables", dest="create_tables", action="store_false")
        parser.add_argument("--migrate-tables", dest="migrate_tables", action="store_true")
        parser.add_argument("--no-migrate-tables", dest="migrate_tables", action="store_false")
        parser.add_argument(
            "--table-id",
            dest="table_id",
            help="Only import the specified table, used for testing",
        )
        parser.set_defaults(create_tables=False)
        parser.set_defaults(create_views=False)
        parser.set_defaults(migrate_tables=True)

    def handle(self, *args, **options):
        """Route imports without views through the graph flow, keeping the old view path intact."""
        self.verbosity = options["verbosity"]
        if options["schema"]:
            root = Path(options["schema"]).resolve()
            if not root.is_dir() or not (root / "datasets").is_dir():
                raise ValueError(
                    "Expected a schema repository directory containing a datasets directory, "
                    f"got {root!s}."
                )
            options["schema"] = root
        elif urlparse(str(options["schema_url"])).scheme not in {"http", "https"}:
            raise ValueError(
                "--schema-url must be an HTTP(S) URL; use the positional schema argument "
                "for local repositories."
            )
        import_graph(self, options)
