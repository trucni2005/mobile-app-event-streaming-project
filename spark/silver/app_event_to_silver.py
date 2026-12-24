from pyspark.sql.functions import col, to_date

from gold import app_daily_kpi

# Bronze lưu mọi cột dạng string: silver ép lại kiểu, schema cố định (không mergeSchema).
# try_cast: giá trị sai định dạng thành null thay vì làm hỏng cả micro-batch
COLUMNS = {
    "event_id": "string",
    "activity_kind": "string",
    "created_at": "timestamp",
    "adid": "string",
    "app_token": "string",
    "store_id": "string",
    "app_name": "string",
    "platform": "string",
    "country": "string",
    "network_name": "string",
    "campaign_name": "string",
    "adgroup_name": "string",
    "creative_name": "string",
    "is_organic": "boolean",
    "installed_at": "timestamp",
    "reporting_revenue": "double",
    "reporting_currency": "string",
    "ad_impressions_count": "double",
    "ad_mediation_platform": "string",
    "ad_revenue_network": "string",
    "ad_revenue_placement": "string",
    "_kafka_timestamp": "timestamp",
}


def run(spark, config):
    table = config["iceberg_table"]
    gold_table = config["gold_table"]

    columns_ddl = ", ".join(f"{name} {dtype}" for name, dtype in COLUMNS.items())
    # event_date theo thời điểm event xảy ra (created_at), không theo lúc vào Kafka như bronze
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} ({columns_ddl}, event_date date)
        USING iceberg
        PARTITIONED BY (event_date)
    """)
    app_daily_kpi.create_table(spark, gold_table)

    # Đọc tiếp các snapshot mới của bảng bronze (bronze chỉ append)
    _input = spark.readStream \
        .format("iceberg") \
        .option("streaming-max-files-per-micro-batch", config["max_files_per_batch"]) \
        .load(config["source_table"])

    def process_batch(batch_df, batch_id):
        session = batch_df.sparkSession
        df = batch_df.select(*[col(name).try_cast(dtype).alias(name) for name, dtype in COLUMNS.items()]) \
            .withColumn("event_date", to_date(col("created_at"))) \
            .dropDuplicates(["event_id"]) \
            .persist()

        dates = [r.event_date for r in df.select("event_date").distinct().collect()]
        if not dates:
            df.unpersist()
            return
        dates_sql = ", ".join(f"DATE '{d}'" for d in dates)

        # Chỉ insert event_id chưa có: batch chạy lại (driver chết trước khi ghi checkpoint)
        # hay Kafka gửi trùng thì cũng không sinh dòng trùng.
        # Lọc t.event_date theo danh sách ngày để chỉ quét các partition liên quan.
        df.createOrReplaceTempView("app_event_batch")
        session.sql(f"""
            MERGE INTO {table} t
            USING app_event_batch s
            ON t.event_id = s.event_id AND t.event_date = s.event_date AND t.event_date IN ({dates_sql})
            WHEN NOT MATCHED THEN INSERT *
        """)
        df.unpersist()

        app_daily_kpi.refresh(session, table, gold_table, dates_sql)

    return _input.writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", config["checkpoint_location"]) \
        .trigger(processingTime=config["trigger_interval"]) \
        .start()
