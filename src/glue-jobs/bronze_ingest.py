import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F

from utils.config import BRONZE, Config
from utils.logger import get_logger
from utils.s3 import build_table_path
from utils.spark import get_glue_context

TABLE = "retail_orders"


def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "source_path"])
    config = Config.from_glue(sys.argv)
    logger = get_logger("bronze_ingest")
    glue_context, job = get_glue_context(args)

    source_path = args["source_path"]
    target = build_table_path(config.bucket, BRONZE, TABLE)
    logger.info(f"reading new raw files from {source_path}")

    dyf = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [source_path], "recurse": True},
        format="csv",
        format_options={"withHeader": True},
        transformation_ctx="bronze_source",
    )

    if dyf.count() == 0:
        logger.info("status=success_empty no new raw files")
        job.commit()
        return

    df = dyf.toDF().withColumn("ingest_date", F.current_date())

    logger.info(f"appending {df.count()} rows to {target}")
    df.write.partitionBy("ingest_date").mode("append").parquet(target)

    job.commit()
    logger.info("status=success bronze ingest completed")


if __name__ == "__main__":
    logger = get_logger("bronze_ingest")
    try:
        main()
    except Exception as exc:
        logger.exception("status=failed bronze ingest: %s", exc)
        raise
