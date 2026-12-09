"""SQLite-каталог и настоящий Iceberg FileIO. Parquet в .runtime — только мост к Spark."""

import json
import os
import sys
from pathlib import Path
import boto3
import pyarrow.parquet as pq
import pyarrow.dataset as ds
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform

BASE = Path(__file__).resolve().parents[1]
CONFIG = json.loads((BASE / "config.json").read_text())


def env():
    values = {}
    path = BASE / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip() and not line.startswith("#"):
                key, value = line.split("=", 1)
                values[key] = value
    return {key: os.environ.get(key, value) for key, value in values.items()}


def s3():
    e = env()
    return boto3.client(
        "s3",
        endpoint_url=e["S3_ENDPOINT"],
        aws_access_key_id=e["S3_ACCESS_KEY"],
        aws_secret_access_key=e["S3_SECRET_KEY"],
        region_name="us-east-1",
    )


def state():
    path = BASE / "data/state.json"
    if not path.exists():
        raise RuntimeError("Сначала выполните python scripts/lab.py setup")
    return json.loads(path.read_text())


def result_dir():
    path = BASE / "results" / state()["run_id"]
    path.mkdir(parents=True, exist_ok=True)
    return path


def save(name, value):
    path = result_dir() / (name + ".json")
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")
    return path


def catalog():
    st, e = state(), env()
    props = {
        "type": "sql",
        "uri": "sqlite:///" + str(BASE / "data" / st["catalog_file"]),
        "warehouse": st["warehouse"],
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
    if st["mode"] == "s3":
        props.update(
            {
                "s3.endpoint": e["S3_ENDPOINT"],
                "s3.access-key-id": e["S3_ACCESS_KEY"],
                "s3.secret-access-key": e["S3_SECRET_KEY"],
                "s3.region": "us-east-1",
                "s3.force-virtual-addressing": "false",
            }
        )
    return load_catalog("lakehouse", **props)


def spark():
    homes = list((BASE / ".tools").glob("*/Contents/Home"))
    if homes:
        os.environ["JAVA_HOME"] = str(homes[0])
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("hw6-lakehouse-variant2")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.local.dir", str(BASE / ".runtime/spark"))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def read_spark(session, identifier, tag=None, fields=("*",)):
    table = catalog().load_table(identifier)
    scan = table.scan(selected_fields=fields)
    if tag:
        # Имя разрешает сам Iceberg, а не сохранённый нами номер снапшота
        scan = scan.use_ref(tag)
    path = BASE / ".runtime" / state()["run_id"] / (identifier + (tag or "current") + ".parquet")
    path.parent.mkdir(parents=True, exist_ok=True)
    reader = scan.to_arrow_batch_reader()
    with pq.ParquetWriter(path, reader.schema) as writer:
        for batch in reader:
            writer.write_batch(batch)
    return session.read.parquet(str(path))


def write_spark(frame, identifier, overwrite=False, partition_month=False):
    path = BASE / ".runtime" / state()["run_id"] / (identifier + "-output")
    frame.coalesce(2).write.mode("overwrite").parquet(str(path))
    arrow = ds.dataset(str(path), format="parquet", exclude_invalid_files=True).to_table()
    cat = catalog()
    namespace = identifier.split(".")[0]
    cat.create_namespace_if_not_exists(namespace)
    if not cat.table_exists(identifier):
        table = cat.create_table(
            identifier,
            schema=arrow.schema,
            properties={"format-version": "2", "write.format.default": "parquet"},
        )
        if partition_month:
            with table.update_spec() as update:
                update.add_field("published_at", MonthTransform(), "published_month")
    else:
        table = cat.load_table(identifier)
        if not overwrite:
            raise RuntimeError(f"{identifier} уже существует. Для нового опыта: setup --new-run")
    if overwrite:
        table.overwrite(arrow)
    else:
        table.append(arrow)
    return table


def describe(identifier):
    table = catalog().load_table(identifier)
    info = {
        "name": identifier,
        "location": table.location(),
        "metadata_location": table.metadata_location,
        "schema": table.schema().model_dump(),
        "partition_spec": table.spec().model_dump(),
        "snapshot_id": table.current_snapshot().snapshot_id,
        "snapshots": table.inspect.snapshots().to_pylist(),
        "files": table.inspect.files().to_pylist(),
    }
    save(identifier.replace(".", "_") + "_metadata", info)
    return info
