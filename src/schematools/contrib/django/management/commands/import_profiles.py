from django.conf import settings
from django.core.management import BaseCommand

from schematools.contrib.django.metadata import import_catalog_metadata


class Command(BaseCommand):
    help = "Import selected profile metadata from a complete schema repository."
    requires_system_checks = []

    def add_arguments(self, parser) -> None:
        parser.add_argument("profile", nargs="*", help="Local profile files to import")
        parser.add_argument(
            "--schema-url",
            default=settings.SCHEMA_URL,
            help="Complete schema repository URL or directory",
        )

    def handle(self, *args, **options) -> None:
        import_catalog_metadata(self, "profile", options["profile"], options["schema_url"])
