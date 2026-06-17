import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F

from utils.catalog import write_to_catalog
from utils.config import BRONZE, SILVER, Config
from utils.logger import get_logger
from utils.partitioning import PARTITION_COLUMNS, add_date_partitions
from utils.s3 import build_table_path
from utils.spark import get_glue_context

TABLE = "retail_orders"
DATE_FORMAT = "dd/MM/yyyy"
SCHEMA = {
    "row_id": "int",
    "order_id": "string",
    "order_date": "date",
    "ship_date": "date",
    "ship_mode": "string",
    "customer_id": "string",
    "customer_name": "string",
    "segment": "string",
    "country": "string",
    "city": "string",
}
DATE_COLUMNS = ["order_date", "ship_date"]

def rename_columns(df):
    return df.toDF(*[c.strip().lower().replace(" ", "_") for c in df.columns])

def cast_columns(df):
    df = df.select(*SCHEMA.keys())
    for column in DATE_COLUMNS:
        df = df.withColumn(column, F.to_date(column, DATE_FORMAT))
    df = df.select(*[F.col(name).cast(dtype) for name, dtype in SCHEMA.items()])
    return df

def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    config = Config.from_glue(sys.argv)
    logger = get_logger("silver_transform")
    glue_context, job = get_glue_context(args)

    source = build_table_path(config.bucket, BRONZE, TABLE)
    logger.info(f"reading new bronze files from {source}")

    dyf = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [source], "recurse": True},
        format="parquet",
        transformation_ctx="silver_source",
    )

    if dyf.count() == 0:
        logger.info("status=success_empty no new bronze files")
        job.commit()
        return

    df = dyf.toDF()
    logger.info(f"read {df.count()} rows from {source}")
    # rename columns
    df = rename_columns(df)
    # cast columns
    df = cast_columns(df)
    null_row_ids = df.filter(F.col("row_id").isNull()).count()
    if null_row_ids:
        logger.warning(f"dropping {null_row_ids} rows with null row_id after cast")
        df = df.filter(F.col("row_id").isNotNull())
    before_dedup = df.count()
    df = df.dropDuplicates(["row_id"])
    logger.info(f"deduplicated {before_dedup} -> {df.count()} rows by row_id")
    # add date partitions
    df = add_date_partitions(df, "order_date")
    # write to catalog
    target = build_table_path(config.bucket, SILVER, TABLE)
    logger.info(f"appending {df.count()} rows to {target}")
    write_to_catalog(
        glue_context,
        df,
        config.database,
        f"{SILVER}_{TABLE}",
        target,
        partition_keys=PARTITION_COLUMNS,
        mode="append",
    )

    job.commit()
    logger.info("status=success silver transform completed")


if __name__ == "__main__":
    logger = get_logger("silver_transform")
    try:
        main()
    except Exception as exc:
        logger.exception("status=failed silver transform: %s", exc)
        raise
