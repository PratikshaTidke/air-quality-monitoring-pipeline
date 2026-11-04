import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

# Make src modules importable when tests are run from project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import config
import schemas
import create_raw_tables


class TestRawTableDefinitions(unittest.TestCase):

    def test_all_configured_tables_have_schemas(self):
        """Every configured raw table must have an explicit schema."""

        create_raw_tables.validate_registry()

        self.assertEqual(
            set(config.RAW_TABLES.values()),
            set(schemas.TABLES.keys()),
        )

        self.assertEqual(len(config.RAW_TABLES), 7)

    def test_every_table_has_fields(self):
        """Every table definition must contain at least one field."""

        for table_name, table_config in schemas.TABLES.items():

            with self.subTest(table=table_name):
                self.assertTrue(table_config["fields"])
                self.assertTrue(
                    all(len(field) == 4 for field in table_config["fields"])
                )

    def test_hourly_table_partitioning(self):
        """Hourly table must be partitioned by datetime_from_utc."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_hours",
        ):
            table = create_raw_tables.build_table_definition(
                "raw_openaq_hours"
            )

        self.assertEqual(
            table.time_partitioning.field,
            "datetime_from_utc",
        )

        self.assertEqual(table.clustering_fields, ["sensor_id"])

    def test_daily_table_has_no_partitioning(self):
        """Daily table should remain unpartitioned as configured."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_days",
        ):
            table = create_raw_tables.build_table_definition(
                "raw_openaq_days"
            )

        self.assertIsNone(table.time_partitioning)
        self.assertEqual(table.clustering_fields, ["sensor_id"])

    def test_precipitation_table_clustering(self):
        """Precipitation table should cluster by grid_cell_id."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openmeteo_precip_daily",
        ):
            table = create_raw_tables.build_table_definition(
                "raw_openmeteo_precip_daily"
            )

        self.assertIsNone(table.time_partitioning)
        self.assertEqual(table.clustering_fields, ["grid_cell_id"])

    def test_existing_matching_table_passes_validation(self):
        """An existing table with the expected definition should pass."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_hours",
        ):
            expected = create_raw_tables.build_table_definition(
                "raw_openaq_hours"
            )

        # This object represents an existing table with the same definition.
        existing = SimpleNamespace(
            schema=expected.schema,
            time_partitioning=expected.time_partitioning,
            clustering_fields=expected.clustering_fields,
            full_table_id=expected.full_table_id,
        )

        # Should not raise an exception.
        create_raw_tables.validate_existing_table(existing, expected)

    def test_api_style_type_names_pass_validation(self):
        """BigQuery returns INTEGER/FLOAT/BOOLEAN; validation must still pass
        for every table (this is how a real existing table looks)."""

        legacy = {"INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN"}

        for table_name in config.RAW_TABLES.values():

            with self.subTest(table=table_name):

                with patch.object(
                    create_raw_tables,
                    "full_table_id",
                    return_value=f"test-project.test_dataset.{table_name}",
                ):
                    expected = create_raw_tables.build_table_definition(
                        table_name
                    )

                api_schema = [
                    bigquery.SchemaField.from_api_repr({
                        "name": field.name,
                        "type": legacy.get(field.field_type, field.field_type),
                        "mode": field.mode,
                    })
                    for field in expected.schema
                ]

                existing = SimpleNamespace(
                    schema=api_schema,
                    time_partitioning=expected.time_partitioning,
                    clustering_fields=expected.clustering_fields,
                    full_table_id=expected.full_table_id,
                )

                # Should not raise an exception.
                create_raw_tables.validate_existing_table(existing, expected)

    def test_schema_mismatch_is_detected(self):
        """A different column definition should raise ValueError."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_hours",
        ):
            expected = create_raw_tables.build_table_definition(
                "raw_openaq_hours"
            )

        wrong_schema = [
            bigquery.SchemaField("wrong_column", "STRING")
        ]

        existing = SimpleNamespace(
            schema=wrong_schema,
            time_partitioning=expected.time_partitioning,
            clustering_fields=expected.clustering_fields,
            full_table_id=expected.full_table_id,
        )

        with self.assertRaises(ValueError):
            create_raw_tables.validate_existing_table(
                existing,
                expected,
            )

    def test_missing_table_triggers_mock_creation(self):
        """A missing table should call create_table on the supplied client."""

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_hours",
        ):
            expected = create_raw_tables.build_table_definition(
                "raw_openaq_hours"
            )

        mock_client = Mock()

        # Simulate a table that does not exist.
        mock_client.get_table.side_effect = NotFound("Table not found")

        # Return the expected table when creation is requested.
        mock_client.create_table.return_value = expected

        with patch.object(
            create_raw_tables,
            "full_table_id",
            return_value="test-project.test_dataset.raw_openaq_hours",
        ):
            result = create_raw_tables.create_or_validate_table(
                mock_client,
                "raw_openaq_hours",
            )

        self.assertEqual(result, "created")
        mock_client.get_table.assert_called_once()
        mock_client.create_table.assert_called_once_with(expected)


if __name__ == "__main__":
    unittest.main(verbosity=2)