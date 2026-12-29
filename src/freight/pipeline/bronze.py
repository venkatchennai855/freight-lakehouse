"""Bronze: one raw, append-only table per source config."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from freight.config import SourceConfig, load_sources

spark = SparkSession.getActiveSession()
LANDING = spark.conf.get("freight.landing")
BRONZE = spark.conf.get("freight.bronze_schema")


def create_bronze_table(source: SourceConfig) -> None:
    @dp.table(
        name=f"{BRONZE}.{source.target}",
        comment=f"Raw {source.name} data, exactly as received",
    )
    def bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", source.format)
            .option("rescuedDataColumn", "_rescued_data")
            .options(**source.reader_options)
            .schema(f"{source.schema}, _rescued_data STRING")
            .load(f"{LANDING}/{source.path}")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )


for config in load_sources():
    create_bronze_table(config)
