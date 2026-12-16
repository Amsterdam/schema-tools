from django.db import migrations, models

from schematools.contrib.django.validators import validate_json


class Migration(migrations.Migration):
    dependencies = [("datasets", "0030_graph_snapshot_and_scope_reference")]
    operations = [
        migrations.AddField(
            model_name=kind,
            name="graph_snapshot",
            field=models.TextField(
                "Graph snapshot", blank=True, null=True, validators=[validate_json]
            ),
        )
        for kind in ("publisher", "scope", "profile")
    ]
