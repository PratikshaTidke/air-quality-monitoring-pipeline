import sys
 
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
 
from config import (
    RAW_TABLES,
    get_env,
    full_table_id,
    setup_gcp_credentials,
)
 
from schemas import TABLES, bq_schema
 
 
# BigQuery returns legacy type names (INTEGER, FLOAT, BOOLEAN) while the
# schemas are written with standard names (INT64, FLOAT64, BOOL).
TYPE_ALIASES = {
    "INT64": "INTEGER",
    "FLOAT64": "FLOAT",
    "BOOL": "BOOLEAN",
    "STRUCT": "RECORD",
}
 
 
# ----------------------------------------------------------------------------
# Validation
# ----------------------------------------------------------------------------
 
def validate_registry():
 
    configured_tables = set(RAW_TABLES.values())
    schema_tables = set(TABLES.keys())
 
    if configured_tables != schema_tables:
 
        missing_schemas = sorted(configured_tables - schema_tables)
        unused_schemas = sorted(schema_tables - configured_tables)
 
        raise ValueError(
            "RAW_TABLES and schemas.TABLES do not match.\n"
            f"Missing schemas: {missing_schemas}\n"
            f"Unused schemas: {unused_schemas}"
        )
 
 
def schema_signature(fields):
    """Compare field names, types and modes in their defined order.
    Both sides are normalized because BigQuery returns legacy type names."""
 
    return [
        (
            field.name,
            TYPE_ALIASES.get(field.field_type.upper(), field.field_type.upper()),
            field.mode.upper(),
        )
        for field in fields
    ]
 
 
def validate_existing_table(existing, expected):
 
    problems = []
 
    # Check column names, types, modes and order.
    actual_schema = schema_signature(existing.schema)
    expected_schema = schema_signature(expected.schema)
 
    if actual_schema != expected_schema:
        problems.append("Schema columns/types/modes/order differ")
 
    # Check time partitioning.
    actual_partition = (
        existing.time_partitioning.field
        if existing.time_partitioning
        else None
    )
 
    expected_partition = (
        expected.time_partitioning.field
        if expected.time_partitioning
        else None
    )
 
    if actual_partition != expected_partition:
        problems.append(
            f"Partition field differs "
            f"(existing={actual_partition}, expected={expected_partition})"
        )
 
    # Check clustering.
    actual_clustering = existing.clustering_fields or []
    expected_clustering = expected.clustering_fields or []
 
    if actual_clustering != expected_clustering:
        problems.append(
            f"Clustering differs "
            f"(existing={actual_clustering}, expected={expected_clustering})"
        )
 
    if problems:
 
        raise ValueError(
            f"\nTable validation failed: {existing.full_table_id}\n"
            + "\n".join(f"  - {problem}" for problem in problems)
            + "\nNo existing table was modified. "
              "Review the difference before making any changes."
        )
 
 
# ----------------------------------------------------------------------------
# Table creation
# ----------------------------------------------------------------------------
 
def build_table_definition(table_name):
 
    table_config = TABLES[table_name]
 
    table = bigquery.Table(
        full_table_id(table_name),
        schema=bq_schema(table_name),
    )
 
    table.description = table_config["description"]
 
    partition_field = table_config["partition_field"]
 
    if partition_field:
 
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=partition_field,
        )
 
    clustering_fields = table_config["clustering_fields"]
 
    if clustering_fields:
        table.clustering_fields = clustering_fields
 
    return table
 
 
def create_or_validate_table(client, table_name):
 
    expected = build_table_definition(table_name)
 
    try:
 
        existing = client.get_table(expected.reference)
 
    except NotFound:
 
        created = client.create_table(expected)
 
        print(f"  CREATED: {created.full_table_id}")
 
        return "created"
 
    # Existing table: validate it without changing its data or structure.
    validate_existing_table(existing, expected)
 
    print(f"  EXISTS + VALIDATED: {existing.full_table_id}")
 
    return "existing"
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
 
def main():
 
    print("\n==============================================")
    print(" BigQuery Raw Table Creation")
    print("==============================================")
 
    try:
 
        # Check that all configured tables have schemas.
        validate_registry()
 
        # Set up service-account credentials.
        setup_gcp_credentials()
 
        project_id = get_env("GCP_PROJECT_ID")
        dataset_id = get_env("BIGQUERY_DATASET_ID")
 
        # Initialize BigQuery client.
        client = bigquery.Client(project=project_id)
 
        dataset_ref = f"{project_id}.{dataset_id}"
 
        # Dataset must already exist.
        dataset = client.get_dataset(dataset_ref)
 
        print(f"\nProject : {project_id}")
        print(f"Dataset : {dataset_id}")
        print(f"Location: {dataset.location}")
 
        created_count = 0
        existing_count = 0
 
        print("\nProcessing raw tables:\n")
 
        # Iterate in the order defined in config.py.
        for table_name in RAW_TABLES.values():
 
            result = create_or_validate_table(
                client,
                table_name,
            )
 
            if result == "created":
                created_count += 1
 
            else:
                existing_count += 1
 
        print("\n==============================================")
        print(" SUMMARY")
        print("==============================================")
 
        print("Total configured tables:", len(RAW_TABLES))
        print("Newly created tables:", created_count)
        print("Existing tables validated:", existing_count)
 
        print("\nAll raw tables are ready!")
        print("No existing table data was overwritten.")
 
    except Exception as exc:
 
        print("\nERROR:", str(exc))
        sys.exit(1)
 
 
if __name__ == "__main__":
    main()
 