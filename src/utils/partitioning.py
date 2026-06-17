from pyspark.sql import functions as F

PARTITION_COLUMNS = ["year", "month", "day"]


def add_date_partitions(df, date_column="order_date"):
    return (
        df.withColumn("year", F.year(F.col(date_column)))
        .withColumn("month", F.month(F.col(date_column)))
        .withColumn("day", F.dayofmonth(F.col(date_column)))
    )
