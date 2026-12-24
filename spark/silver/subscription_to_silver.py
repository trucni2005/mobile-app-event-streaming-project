from pyspark.sql import Window
from pyspark.sql.functions import col, row_number

from gold import subscription_kpi

# Trạng thái hiện tại của từng gói (1 dòng / id), dựng lại từ changelog CDC ở bronze.
# try_cast: giá trị sai định dạng thành null thay vì làm hỏng cả micro-batch
COLUMNS = {
    "id": "int",
    "original_transaction_id": "string",
    "adid": "string",
    "app_token": "string",
    "store_id": "string",
    "platform": "string",
    "product_id": "string",
    "sales_region": "string",
    "price": "decimal(18,6)",
    "currency": "string",
    "status": "string",
    "auto_renew": "boolean",
    "renewal_count": "int",
    "purchased_at": "timestamp",
    "expires_at": "timestamp",
    "cancelled_at": "timestamp",
    "updated_at": "timestamp",
}


def run(spark, config):
    table = config["iceberg_table"]
    gold_table = config["gold_table"]

    # _lsn: vị trí của thay đổi trong WAL, tăng dần -> so sánh để biết bản nào mới hơn
    columns_ddl = ", ".join(f"{name} {dtype}" for name, dtype in COLUMNS.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns_ddl}, _lsn bigint) USING iceberg")

    _input = spark.readStream \
        .format("iceberg") \
        .option("streaming-max-files-per-micro-batch", config["max_files_per_batch"]) \
        .load(config["source_table"])

    assignments = ", ".join(f"{name} = s.{name}" for name in [*COLUMNS, "_lsn"])
    insert_columns = ", ".join([*COLUMNS, "_lsn"])
    insert_values = ", ".join(f"s.{name}" for name in [*COLUMNS, "_lsn"])

    def process_batch(batch_df, batch_id):
        session = batch_df.sparkSession
        changes = batch_df.select(
            *[col(name).try_cast(dtype).alias(name) for name, dtype in COLUMNS.items()],
            col("__lsn").try_cast("bigint").alias("_lsn"),
            col("__op").alias("_op"),
        )
        # 1 gói có thể đổi nhiều lần trong 1 batch: chỉ giữ thay đổi cuối cùng
        latest = changes \
            .withColumn("rn", row_number().over(Window.partitionBy("id").orderBy(col("_lsn").desc()))) \
            .filter(col("rn") == 1) \
            .drop("rn")
        if latest.isEmpty():
            return

        # s._lsn > t._lsn: batch chạy lại hoặc Debezium gửi lại thay đổi cũ thì bỏ qua, không ghi đè bản mới hơn
        latest.createOrReplaceTempView("subscription_batch")
        session.sql(f"""
            MERGE INTO {table} t
            USING subscription_batch s
            ON t.id = s.id
            WHEN MATCHED AND s._lsn > t._lsn AND s._op = 'd' THEN DELETE
            WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET {assignments}
            WHEN NOT MATCHED AND s._op != 'd' THEN INSERT ({insert_columns}) VALUES ({insert_values})
        """)

        subscription_kpi.refresh(session, table, gold_table)

    return _input.writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", config["checkpoint_location"]) \
        .trigger(processingTime=config["trigger_interval"]) \
        .start()
