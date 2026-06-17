import os
from dataclasses import dataclass

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"

DEFAULT_BUCKET = "hema-retail-sales"
DEFAULT_DATABASE = "retail_sales"


@dataclass(frozen=True)
class Config:
    bucket: str
    database: str
    region: str = "eu-west-1"

    @classmethod
    def from_env(cls):
        return cls(
            bucket=os.environ.get("DATA_BUCKET", DEFAULT_BUCKET),
            database=os.environ.get("GLUE_DATABASE", DEFAULT_DATABASE),
            region=os.environ.get("AWS_REGION", "eu-west-1"),
        )

    @classmethod
    def from_glue(cls, argv):
        from awsglue.utils import getResolvedOptions

        try:
            args = getResolvedOptions(argv, ["DATA_BUCKET", "GLUE_DATABASE"])
            return cls(
                bucket=args["DATA_BUCKET"],
                database=args["GLUE_DATABASE"],
                region=os.environ.get("AWS_REGION", "eu-west-1"),
            )
        except Exception:
            return cls.from_env()
