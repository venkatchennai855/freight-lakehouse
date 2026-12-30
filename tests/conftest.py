import os
import sys
from pathlib import Path

import pytest

from freight.config import load_sources
from freight.generator import GeneratorSettings, build, write

ROOT = Path(__file__).parents[1]


@pytest.fixture(scope="session")
def spark():
    """A small local Spark session. Uses the Java in .tools if there is one."""
    if portable := sorted((ROOT / ".tools").glob("jdk-17*")):
        os.environ["JAVA_HOME"] = str(portable[-1])
    os.environ["PYSPARK_PYTHON"] = sys.executable

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("freight-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def landed(spark, tmp_path_factory):
    out = tmp_path_factory.mktemp("landed")
    dataset = build(GeneratorSettings(customers=10, shipments=60))
    write(dataset, out)
    # Files are named one by one: Spark cannot list folders on Windows by itself.
    frames = {
        source.name: spark.read.format(source.format)
        .options(**source.reader_options)
        .schema(source.schema)
        .load([file.as_posix() for file in sorted((out / "landing" / source.path).iterdir())])
        for source in load_sources()
    }
    return frames, dataset.answer_key
