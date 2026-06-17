import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.catalog import read_from_catalog, write_to_catalog
from utils.config import GOLD, SILVER, Config
from utils.logger import get_logger
from utils.partitioning import PARTITION_COLUMNS, add_date_partitions
from utils.s3 import build_table_path
from utils.spark import get_glue_context

SOURCE_TABLE = "retail_orders"
TABLE = "sales"


def to_sales(df):
    return df.select(
        F.col("order_id"),
        F.col("order_date"),
        F.col("ship_date").alias("shipment_date"),
        F.col("ship_mode").alias("shipment_mode"),
        F.col("city"),
    ).dropDuplicates(["order_id"])


def merge_sales(existing, new_sales):
    combined = existing.unionByName(new_sales, allowMissingColumns=True)
    
    w = Window.partitionBy("order_id").orderBy(F.col("order_date").desc())
    
    return (
        combined
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    config = Config.from_glue(sys.argv)
    logger = get_logger("gold_sales")
    glue_context, job = get_glue_context(args)

    source_table = f"{SILVER}_{SOURCE_TABLE}"
    logger.info(f"reading new silver rows from {source_table}")

    dyf = read_from_catalog(
        glue_context,
        config.database,
        source_table,
        transformation_ctx="gold_sales_source",
    )

    if dyf.count() == 0:
        logger.info("status=success_empty no new silver rows")
        job.commit()
        return
    
    # Logic for late-arriving orders
    new_sales = add_date_partitions(to_sales(dyf.toDF()), "order_date")

    target_table = f"{GOLD}_{TABLE}"
    spark = glue_context.spark_session

    if spark.catalog.tableExists(config.database, target_table):
        logger.info(f"merging {new_sales.count()} new rows into existing {target_table}")
        existing = read_from_catalog(
            glue_context,
            config.database,
            target_table,
            transformation_ctx="gold_sales_existing",
        ).toDF()
        sales = merge_sales(existing, new_sales)
        write_mode = "overwrite"
    else:
        logger.info(f"creating {target_table} with {new_sales.count()} rows")
        sales = new_sales
        write_mode = "append"

    target = build_table_path(config.bucket, GOLD, TABLE)
    logger.info(f"writing {sales.count()} rows to {target}")
    write_to_catalog(
        glue_context,
        sales,
        config.database,
        target_table,
        target,
        partition_keys=PARTITION_COLUMNS,
        mode=write_mode,
    )

    job.commit()
    logger.info("status=success gold sales completed")


if __name__ == "__main__":
    logger = get_logger("gold_sales")
    try:
        main()
    except Exception as exc:
        logger.exception("status=failed gold sales: %s", exc)
        raise
