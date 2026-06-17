import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F

from utils.catalog import read_from_catalog, write_to_catalog
from utils.config import GOLD, SILVER, Config
from utils.logger import get_logger
from utils.s3 import build_table_path
from utils.spark import get_glue_context

SOURCE_TABLE = "retail_orders"
TABLE = "customer"


def get_max_order_date(df):
    return df.select(F.max("order_date")).collect()[0][0]

def split_customer_name(df):
    trimmed = F.trim(F.col("customer_name"))
    first = F.split(trimmed, " ").getItem(0)
    last = F.trim(F.regexp_replace(trimmed, r"^\S+\s*", ""))
    return df.withColumn("customer_first_name", first).withColumn(
        "customer_last_name", F.when(last == "", F.lit(None)).otherwise(last)
    )


def to_gold_customer(silver_df, anchor_date):
    df = split_customer_name(silver_df)

    anchor = F.lit(str(anchor_date)).cast("date")
    one_month_ago = F.add_months(anchor, -1)
    six_months_ago = F.add_months(anchor, -6)

    in_last_month = F.when(
        F.col("order_date") >= one_month_ago, F.col("order_id")
    )
    in_last_6_months = F.when(
        F.col("order_date") >= six_months_ago, F.col("order_id")
    )

    agg = df.groupBy(
        "customer_id",
        "customer_first_name",
        "customer_last_name",
        F.col("segment").alias("customer_segment"),
        "country",
    ).agg(
        F.countDistinct(in_last_month).alias("orders_last_month"),
        F.countDistinct(in_last_6_months).alias("orders_last_6_months"),
        F.countDistinct("order_id").alias("total_orders"),
    )
    return agg

def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    config = Config.from_glue(sys.argv)
    logger = get_logger("gold_customer")
    glue_context, job = get_glue_context(args)


    df  = read_from_catalog(glue_context, config.database, f"{SILVER}_{SOURCE_TABLE}").toDF()

    max_order_date = get_max_order_date(df)
    logger.info(f"max order date: {max_order_date}")
    customer = to_gold_customer(df, max_order_date)

    target = build_table_path(config.bucket, GOLD, TABLE)
    logger.info(f"writing {customer.count()} rows to {target}")
    write_to_catalog(
        glue_context,
        customer,
        config.database,
        f"{GOLD}_{TABLE}",
        target,
        partition_keys=None,
        mode="overwrite",
    )

    job.commit()
    logger.info("status=success gold customer completed")


if __name__ == "__main__":
    logger = get_logger("gold_customer")
    try:
        main()
    except Exception as exc:
        logger.exception("status=failed gold customer: %s", exc)
        raise
