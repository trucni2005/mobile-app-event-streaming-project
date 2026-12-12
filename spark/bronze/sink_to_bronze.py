from functools import reduce

import requests
from pyspark.sql.functions import col, expr, from_unixtime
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

    _input = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", config["kafka_bootstrap_servers"]) \
        .option("subscribe", config["kafka_topic"]) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "true") \
        .load()

    schema_registry_url = config.get("schema_registry_url", "http://schema-registry:8081")

    def process_batch(batch_df, batch_id):
        # Confluent wire format: [magic 1B][schema id 4B][avro payload]
        df = batch_df.select(
            expr("cast(conv(hex(substring(value, 2, 4)), 16, 10) as int)").alias("schema_id"),
            expr("substring(value, 6, length(value) - 5)").alias("payload"),
        ).persist()  # df dùng nhiều lần -> tránh đọc lại Kafka

        schema_ids = [r.schema_id for r in df.select("schema_id").distinct().collect()]
        if not schema_ids:
            df.unpersist()
            return

        # Decode từng nhóm message bằng đúng writer schema của nó
        parts = [
            df.filter(col("schema_id") == sid)
              .select(from_avro(col("payload"), _fetch_schema_by_id(schema_registry_url, sid)).alias("data"))
              .select("data.*")
            for sid in schema_ids
        ]

        out = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts) \
            .withColumn("event_date", from_unixtime(col("created_at") / 1000000, "yyyy-MM-dd").cast("date"))

        table = config["iceberg_table"]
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
