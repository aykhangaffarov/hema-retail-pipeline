from awsglue.dynamicframe import DynamicFrame


def write_to_catalog(glue_context, df, database, table, path, partition_keys=None, mode="append"):
    if mode == "overwrite":
        glue_context.purge_s3_path(path, options={"retentionPeriod": 0})

    dyf = DynamicFrame.fromDF(df, glue_context, table)
    sink = glue_context.getSink(
        connection_type="s3",
        path=path,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partition_keys or [],
    )
    sink.setCatalogInfo(catalogDatabase=database, catalogTableName=table)
    sink.setFormat("glueparquet")
    sink.writeFrame(dyf)


def read_from_catalog(glue_context, database, table, transformation_ctx=None):
    return glue_context.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table,
        transformation_ctx=transformation_ctx or f"{table}_source",
    )
