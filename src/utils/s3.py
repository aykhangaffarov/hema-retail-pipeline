def build_layer_path(bucket, layer):
    return f"s3://{bucket}/{layer}"


def build_table_path(bucket, layer, table):
    return f"{build_layer_path(bucket, layer)}/{table}"
