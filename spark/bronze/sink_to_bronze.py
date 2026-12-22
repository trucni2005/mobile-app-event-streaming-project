from functools import reduce

import requests
from pyspark.sql.functions import col, expr, to_date
from pyspark.sql.avro.functions import from_avro

# Schema theo id là bất biến -> cache vĩnh viễn trên driver
_schema_cache = {}


def _fetch_schema_by_id(schema_registry_url: str, schema_id: int) -> str:
    if schema_id not in _schema_cache:
        response = requests.get(f"{schema_registry_url}/schemas/ids/{schema_id}")
        response.raise_for_status()
        _schema_cache[schema_id] = response.json()["schema"]
    return _schema_cache[schema_id]


def run(spark, config):
    spark.conf.set("spark.sql.shuffle.partitions", str(config["shuffle_partitions"]))
    # Ghi theo tên cột: cột mới (mergeSchema) nằm cuối bảng, còn DataFrame có event_date ở cuối
    spark.conf.set("spark.sql.iceberg.check-ordering", "false")

    table = config["iceberg_table"]
    # REST catalog không tự tạo namespace khi tạo bảng (hadoop catalog thì có, vì chỉ là thư mục)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table.rsplit('.', 1)[0]}")

    _input = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", config["kafka_bootstrap_servers"]) \
        .option("subscribe", config["kafka_topic"]) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "true") \
        .load()

    schema_registry_url = config["schema_registry_url"]

    def process_batch(batch_df, batch_id):
        # Confluent wire format: [magic 1B][schema id 4B][avro payload]
        df = batch_df.select(
            expr("cast(conv(hex(substring(value, 2, 4)), 16, 10) as int)").alias("schema_id"),
            expr("substring(value, 6, length(value) - 5)").alias("payload"),
            col("timestamp").alias("kafka_timestamp"),
        ).persist()  # df dùng nhiều lần -> tránh đọc lại Kafka

        schema_ids = [r.schema_id for r in df.select("schema_id").distinct().collect()]
        if not schema_ids:
            df.unpersist()
            return

        # Decode từng nhóm message bằng đúng writer schema của nó, rồi cast hết cột payload sang string:
        # Postgres đổi kiểu cột thì bronze vẫn ghi được, silver parse theo _schema_id
        def decode(sid):
            decoded = df.filter(col("schema_id") == sid).select(
                col("schema_id").alias("_schema_id"),
                col("kafka_timestamp").alias("_kafka_timestamp"),
                from_avro(col("payload"), _fetch_schema_by_id(schema_registry_url, sid)).alias("data"),
            )
            fields = decoded.schema["data"].dataType.fieldNames()
            return decoded.select(
                "_schema_id",
                "_kafka_timestamp",
                *[col("data").getField(f).cast("string").alias(f) for f in fields],
            )

        parts = [decode(sid) for sid in schema_ids]

        # event_date theo thời điểm message vào Kafka: không phụ thuộc kiểu cột trong payload
        out = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts) \
            .withColumn("event_date", to_date(col("_kafka_timestamp")))

        if not spark.catalog.tableExists(table):
            # Lần đầu: tạo bảng, partition theo event_date, cho phép schema evolution
            out.writeTo(table) \
                .partitionedBy(col("event_date")) \
                .tableProperty("write.spark.accept-any-schema", "true") \
                .create()
        else:
            out.writeTo(table).option("mergeSchema", "true").append()
        df.unpersist()

    return _input.writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", config["checkpoint_location"]) \
        .trigger(processingTime=config["trigger_interval"]) \
        .start()
