import pytest
from django.core.management import BaseCommand
from django.db import DEFAULT_DB_ALIAS, connections
from django.db.migrations import Migration
from django.db.migrations.operations import RemoveField, RunSQL
from django.db.migrations.state import ProjectState

from schematools.contrib.django.management.commands.migration_helpers import execute_migration

pytestmark = pytest.mark.django_db


def test_failed_migration_reports_collected_sql_and_propagates_error(capsys):
    connection = connections[DEFAULT_DB_ALIAS]
    migration = Migration("broken", "migration_test")
    migration.operations = [
        RunSQL("SELECT 1;"),
        RemoveField("missing", "id"),
    ]

    with pytest.raises(KeyError, match="missing"):
        execute_migration(BaseCommand(), connection, ProjectState(), migration)

    output = capsys.readouterr().out
    assert "-- Migration broken for dataset migration_test" in output
    assert "SELECT 1;" in output


def test_comment_only_migration_skips_sql_execution(capsys):
    connection = connections[DEFAULT_DB_ALIAS]
    migration = Migration("noop", "migration_test")
    migration.operations = [RunSQL(RunSQL.noop)]
    state = ProjectState()
    statements = []

    def observe(execute, sql, params, many, context):
        statements.append(sql)
        return execute(sql, params, many, context)

    with connection.execute_wrapper(observe):
        result = execute_migration(BaseCommand(), connection, state, migration)

    assert result is state
    assert not any("-- Raw SQL operation" in statement for statement in statements)
    assert (
        "-- No actual SQL statements generated, skipping this migration" in capsys.readouterr().out
    )
