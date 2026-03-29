import io
import json

import dagster as d
import pyarrow as pa
import pyarrow.parquet as pq

from dagster_etl.resources.redshift_resource import RedshiftResource
from dagster_etl.resources.s3_client_resource import S3ClientResource

S3_BUCKET = "ticketswap-braze"
S3_PREFIX = "unified-user-profile/retl_braze_user_profile_/"
MAX_FILE_SIZE_BYTES = 512_000_000
BATCH_SIZE = 100_000


@d.asset(
    name="braze_user_profile_export",
    description="Export user profile data to S3 as Parquet files with a JSON payload column for Braze ingestion.",
    group_name="braze",
    compute_kind="python",
    retry_policy=d.RetryPolicy(
        max_retries=3,
        delay=5,
        backoff=d.Backoff.LINEAR,
        jitter=d.Jitter.PLUS_MINUS,
    ),
)
def braze_user_profile_export(
    context: d.AssetExecutionContext,
    redshift: RedshiftResource,
    s3: S3ClientResource,
):
    # Get column names from the table
    schema = "dbt"
    table = "retl_braze_user_profile"
    columns = redshift.get_columns(context=context, schema=schema, table_name=table)
    column_names = [col["name"] for col in columns]

    context.log.info(f"Columns in {schema}.{table}: {column_names}")

    # Identify payload field columns (everything except updated_at and external_id)
    meta_columns = {"updated_at", "external_id"}
    payload_columns = [col for col in column_names if col not in meta_columns]

    context.log.info(f"Payload columns: {payload_columns}")

    # Fetch all rows
    rows = redshift.query(
        f"select {', '.join(column_names)} from {schema}.{table}",
        return_results=True,
    )

    context.log.info(f"Fetched {len(rows)} rows from {schema}.{table}")

    # Snapshot existing files before writing new ones
    existing_keys = s3.list_objects(bucket=S3_BUCKET, prefix=S3_PREFIX)

    # Build column index lookup
    col_idx = {name: i for i, name in enumerate(column_names)}

    # Process rows in batches and write Parquet files
    new_keys = []
    for batch_start in range(0, len(rows), BATCH_SIZE):
        batch = rows[batch_start : batch_start + BATCH_SIZE]

        updated_at_list = []
        external_id_list = []
        payload_list = []

        for row in batch:
            updated_at_list.append(row[col_idx["updated_at"]])
            external_id_list.append(row[col_idx["external_id"]])

            payload = {}
            for col in payload_columns:
                value = row[col_idx[col]]
                # Parse JSON strings back into native types
                if isinstance(value, str) and value.startswith(("[", "{")):
                    try:
                        value = json.loads(value)
                    except (json.JSONDecodeError, ValueError):
                        pass
                payload[col] = value

            payload_list.append(json.dumps(payload))

        arrow_table = pa.table(
            {
                "updated_at": pa.array(updated_at_list, type=pa.timestamp("us")),
                "external_id": pa.array(external_id_list, type=pa.int64()),
                "payload": pa.array(payload_list, type=pa.string()),
            }
        )

        buffer = io.BytesIO()
        pq.write_table(arrow_table, buffer)
        parquet_bytes = buffer.getvalue()

        if len(parquet_bytes) > MAX_FILE_SIZE_BYTES:
            context.log.warning(
                f"Parquet file for batch starting at {batch_start} is {len(parquet_bytes)} bytes, "
                f"exceeding the {MAX_FILE_SIZE_BYTES} byte limit. Consider reducing BATCH_SIZE."
            )

        s3_key = f"{S3_PREFIX}part_{len(new_keys):04d}.parquet"
        s3.put_object(bucket=S3_BUCKET, key=s3_key, body=parquet_bytes)
        new_keys.append(s3_key)
        context.log.info(f"Wrote s3://{S3_BUCKET}/{s3_key} ({len(batch)} rows, {len(parquet_bytes)} bytes)")

    # Delete old files only after all new files are written successfully
    stale_keys = [key for key in existing_keys if key not in new_keys]
    for key in stale_keys:
        s3.client.delete_object(Bucket=S3_BUCKET, Key=key)
    if stale_keys:
        context.log.info(f"Deleted {len(stale_keys)} stale files from s3://{S3_BUCKET}/{S3_PREFIX}")

    context.log.info(f"Export complete: {len(rows)} rows across {len(new_keys)} Parquet files")

    yield d.Output(
        value=None,
        metadata={
            "row_count": d.MetadataValue.int(len(rows)),
            "file_count": d.MetadataValue.int(len(new_keys)),
            "s3_path": d.MetadataValue.text(f"s3://{S3_BUCKET}/{S3_PREFIX}"),
        },
    )
