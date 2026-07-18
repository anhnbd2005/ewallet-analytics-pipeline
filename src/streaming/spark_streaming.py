import os
import json
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col,
    to_timestamp,
    current_timestamp,
    coalesce,
    when,
    concat_ws,
    lit,
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

print("Dang khoi tao Spark Session va tai thu vien Kafka...")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "wallet-transactions")

CLICKHOUSE_HTTP_URL = os.getenv("CLICKHOUSE_HTTP_URL")

if not CLICKHOUSE_HTTP_URL:
    required_clickhouse_env = [
        "CLICKHOUSE_USER",
        "CLICKHOUSE_PASSWORD",
        "CLICKHOUSE_DB",
    ]
    missing_clickhouse_env = [
        name for name in required_clickhouse_env if not os.getenv(name)
    ]

    if missing_clickhouse_env:
        raise RuntimeError(
            "Missing ClickHouse configuration: "
            + ", ".join(missing_clickhouse_env)
        )

    clickhouse_host = os.getenv("CLICKHOUSE_HOST", "localhost")
    clickhouse_http_port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    CLICKHOUSE_HTTP_URL = (
        f"http://{clickhouse_host}:{clickhouse_http_port}/"
        f"?user={os.getenv('CLICKHOUSE_USER')}"
        f"&password={os.getenv('CLICKHOUSE_PASSWORD')}"
        f"&database={os.getenv('CLICKHOUSE_DB')}"
    )

spark = SparkSession.builder \
    .appName("EWalletRealTimeAnalytics") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Khoi tao hoan tat. Dang ket noi toi Kafka...")

schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("wallet_id", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("ingested_at", StringType(), True)
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

json_df = kafka_df.select(
    col("value").cast("string").alias("raw_payload"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("kafka_timestamp"),
)

parsed_df = json_df.select(
    "*",
    from_json(col("raw_payload"), schema).alias("data"),
).select(
    "raw_payload",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "data.*",
)

prepared_df = parsed_df.select(
    "raw_payload",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    col("transaction_id"),
    col("wallet_id"),
    col("transaction_type"),
    col("amount").cast("decimal(18,2)").alias("amount"),
    col("status"),
    to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss").alias("created_at"),
    coalesce(
        to_timestamp(col("ingested_at"), "yyyy-MM-dd HH:mm:ss"),
        current_timestamp(),
    ).alias("ingested_at"),
)

validated_df = prepared_df.withColumn(
    "error_reason",
    concat_ws(
        "; ",
        when(
            col("transaction_id").isNull() | (col("transaction_id") == ""),
            lit("missing_transaction_id"),
        ),
        when(
            col("wallet_id").isNull() | (col("wallet_id") == ""),
            lit("missing_wallet_id"),
        ),
        when(
            col("transaction_type").isNull(),
            lit("missing_transaction_type"),
        ),
        when(
            col("transaction_type").isNotNull()
            & ~col("transaction_type").isin("withdraw", "payment", "transfer", "topup"),
            lit("invalid_transaction_type"),
        ),
        when(
            col("amount").isNull(),
            lit("missing_or_invalid_amount"),
        ),
        when(
            col("amount").isNotNull() & (col("amount") <= 0),
            lit("non_positive_amount"),
        ),
        when(
            col("status").isNull(),
            lit("missing_status"),
        ),
        when(
            col("status").isNotNull()
            & ~col("status").isin("success", "failed", "pending"),
            lit("invalid_status"),
        ),
        when(
            col("created_at").isNull(),
            lit("missing_or_invalid_created_at"),
        ),
    ),
)


def post_json_each_row(table_name, columns, rows):
    lines = [json.dumps(row.asDict(), ensure_ascii=False) for row in rows]
    sql = (
        f"INSERT INTO {table_name} ({', '.join(columns)}) "
        "FORMAT JSONEachRow\n"
        + "\n".join(lines)
    )

    req = urllib.request.Request(
        CLICKHOUSE_HTTP_URL,
        data=sql.encode("utf-8"),
        method="POST"
    )

    with urllib.request.urlopen(req, timeout=30) as response:
        result = response.read().decode("utf-8")
        if result.strip():
            print(result)


def write_valid_rows(valid_batch, batch_id):
    output_df = valid_batch.selectExpr(
        "transaction_id",
        "wallet_id",
        "transaction_type",
        "CAST(amount AS DOUBLE) AS amount",
        "status",
        "date_format(created_at, 'yyyy-MM-dd HH:mm:ss') AS created_at",
        "date_format(ingested_at, 'yyyy-MM-dd HH:mm:ss') AS ingested_at"
    )

    post_json_each_row(
        "fact_wallet_transaction",
        [
            "transaction_id",
            "wallet_id",
            "transaction_type",
            "amount",
            "status",
            "created_at",
            "ingested_at",
        ],
        output_df.collect(),
    )
    print(f"Batch {batch_id}: valid rows written to ClickHouse")


def write_rejected_rows(invalid_batch, batch_id):
    output_df = invalid_batch.selectExpr(
        "raw_payload",
        "transaction_id",
        "wallet_id",
        "transaction_type",
        "CAST(amount AS DOUBLE) AS amount",
        "status",
        "date_format(created_at, 'yyyy-MM-dd HH:mm:ss') AS created_at",
        "date_format(ingested_at, 'yyyy-MM-dd HH:mm:ss') AS ingested_at",
        "error_reason",
        "CAST(kafka_partition AS INT) AS kafka_partition",
        "CAST(kafka_offset AS BIGINT) AS kafka_offset",
        "date_format(kafka_timestamp, 'yyyy-MM-dd HH:mm:ss') AS kafka_timestamp"
    )

    post_json_each_row(
        "rejected_wallet_transaction",
        [
            "raw_payload",
            "transaction_id",
            "wallet_id",
            "transaction_type",
            "amount",
            "status",
            "created_at",
            "ingested_at",
            "error_reason",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        ],
        output_df.collect(),
    )
    print(f"Batch {batch_id}: rejected rows written to ClickHouse")


def write_to_clickhouse(batch_df, batch_id):
    batch_df.persist()

    try:
        valid_batch = batch_df.filter(col("error_reason") == "")
        invalid_batch = batch_df.filter(col("error_reason") != "")

        valid_count = valid_batch.count()
        invalid_count = invalid_batch.count()

        print(f"Batch {batch_id}: valid={valid_count}, invalid={invalid_count}")

        if valid_count > 0:
            write_valid_rows(valid_batch, batch_id)

        if invalid_count > 0:
            write_rejected_rows(invalid_batch, batch_id)
    finally:
        batch_df.unpersist()


print("Bat dau ghi du lieu thoi gian thuc vao ClickHouse (nhan Ctrl+C de dung)...")
query = validated_df.writeStream \
    .foreachBatch(write_to_clickhouse) \
    .option(
        "checkpointLocation",
        "/tmp/checkpoints/fact_wallet_transaction"
    ) \
    .start()

query.awaitTermination()
