"""Shared catalog + schema for the local Iceberg prototype."""
import os
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestamptzType

S3 = {
    "s3.endpoint": os.environ.get("S3_ENDPOINT", "http://slate-an-rustfs:9000"),
    "s3.access-key-id": "slatelocal",
    "s3.secret-access-key": "slatelocalsecret",
    "s3.path-style-access": "true",
    "s3.region": "us-east-1",
}
NAMESPACE = "analytics"

SCHEMA = Schema(
    NestedField(1, "uuid", StringType(), required=True),
    NestedField(2, "team_id", IntegerType(), required=True),
    NestedField(3, "event", StringType(), required=True),
    NestedField(4, "distinct_id", StringType(), required=True),
    NestedField(5, "timestamp", TimestamptzType(), required=True),
    NestedField(6, "session_id", StringType(), required=False),
    NestedField(7, "browser", StringType(), required=False),
    NestedField(8, "os", StringType(), required=False),
    NestedField(9, "country", StringType(), required=False),
    NestedField(10, "current_url", StringType(), required=False),
    NestedField(11, "properties", StringType(), required=False),
    NestedField(12, "_shard", IntegerType(), required=True),
    NestedField(13, "_seq", LongType(), required=True),
)
SPEC = PartitionSpec(PartitionField(source_id=5, field_id=1000, transform=DayTransform(), name="day"))
ARROW = pa.schema([
    pa.field("uuid", pa.string(), nullable=False),
    pa.field("team_id", pa.int32(), nullable=False),
    pa.field("event", pa.string(), nullable=False),
    pa.field("distinct_id", pa.string(), nullable=False),
    pa.field("timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("session_id", pa.string()),
    pa.field("browser", pa.string()),
    pa.field("os", pa.string()),
    pa.field("country", pa.string()),
    pa.field("current_url", pa.string()),
    pa.field("properties", pa.string()),
    pa.field("_shard", pa.int32(), nullable=False),
    pa.field("_seq", pa.int64(), nullable=False),
])


CREDENTIAL = os.environ.get("CATALOG_CREDENTIAL", "exporter:exporter-secret")


def catalog(credential: str = CREDENTIAL, storage: bool = True):
    """OAuth2 client credentials against the slate catalog; storage=False relies on vended credentials."""
    extra = S3 if storage else {}
    return load_catalog("local", type="rest", uri=os.environ.get("CATALOG_URI", "http://slate-an-catalog:8181"), warehouse="s3://warehouse/", credential=credential, scope="catalog", **extra)


# PyIceberg 0.12 rebases a conflicting append and retries it, dropping the
# assert-current-snapshot requirement (Transaction._rebuild_for_retry). Our
# exactly-once export needs a conflict to FAIL so it can re-check the
# committed seq ranges first, so automatic commit retries are disabled.
TABLE_PROPS = {"write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": str(128 << 20), "commit.retry.num-retries": "0", "write.parquet.row-group-limit": "16384"}


def table(name: str, rebase: bool = False):
    cat = catalog()
    try:
        return cat.load_table(f"{NAMESPACE}.{name}")
    except NoSuchTableError:
        pass
    try:
        cat.create_namespace(NAMESPACE)
    except NamespaceAlreadyExistsError:
        pass
    try:
        props = {k: v for k, v in TABLE_PROPS.items() if not (rebase and k == "commit.retry.num-retries")}
        return cat.create_table(f"{NAMESPACE}.{name}", schema=SCHEMA, partition_spec=SPEC, properties=props)
    except TableAlreadyExistsError:
        return cat.load_table(f"{NAMESPACE}.{name}")
