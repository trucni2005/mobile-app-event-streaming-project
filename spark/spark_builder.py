import importlib
import os

import yaml
from pyspark.sql import SparkSession

CONFIG_JOBS = [
    'bronze.sink_app_event_to_bronze',
    'bronze.sink_subscription_cdc_to_bronze',
    'silver.app_event_to_silver',
    'silver.subscription_to_silver',
]


def create_spark_session(app_name: str, iceberg_catalog: str, iceberg_warehouse: str) -> SparkSession:
    catalog = f"spark.sql.catalog.{iceberg_catalog}"
    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    region = os.getenv("AWS_REGION")
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.driver.extraClassPath", "/opt/spark/jars/*")
        .config("spark.executor.extraClassPath", "/opt/spark/jars/*")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
        # Glue catalog: Spark và Trino cùng hỏi 1 catalog nên thấy cùng bảng
        .config(f"{catalog}.type", "glue")
        .config(f"{catalog}.warehouse", iceberg_warehouse)
        .config(f"{catalog}.client.region", region)
        # Bảng Iceberg đọc/ghi qua S3FileIO, chạy cả trên executor (pod worker không có env AWS_*)
        # -> key truyền qua property của catalog, Iceberg gửi kèm FileIO xuống executor
        .config(f"{catalog}.s3.access-key-id", access_key)
        .config(f"{catalog}.s3.secret-access-key", secret_key)
        # Checkpoint của Structured Streaming đi qua Hadoop FS (s3a://)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def load_job_config(layer: str, job: str) -> dict:
    config_path = os.path.join(os.path.dirname(__file__), layer, "config.yaml")
    with open(config_path) as f:
        all_config = yaml.safe_load(f)
    return all_config[job]


def wait_for_table(spark, table):
    # Bảng bronze do job bronze tạo ở micro-batch đầu tiên. Job silver đọc bảng chưa có thì driver lỗi,
    # restart rồi lại lỗi trước khi bronze kịp tạo bảng -> chờ ở đây, các query bronze vẫn chạy ở thread riêng.
    # awaitAnyTermination(30) thay cho sleep: query bronze nào lỗi trong lúc chờ thì ném lỗi luôn
    while not spark.catalog.tableExists(table):
        print(f"waiting for {table}")
        spark.streams.awaitAnyTermination(30)


def main():
    env = os.getenv("ENV", "dev")
    kafka_bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka-0.kafka.streaming:9092,kafka-1.kafka.streaming:9092,kafka-2.kafka.streaming:9092",
    )
    schema_registry_url = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry.streaming:8081")
    iceberg_catalog = os.getenv("ICEBERG_CATALOG", "catalog")
    # Bucket do Terraform tạo (infra/), tên có account id nên không có default
    bucket = os.environ["LAKEHOUSE_BUCKET"]
    iceberg_warehouse = os.getenv("ICEBERG_WAREHOUSE", f"s3://{bucket}/{env}")

    spark = create_spark_session("StreamingJobs", iceberg_catalog, iceberg_warehouse)

    for job_key in CONFIG_JOBS:
        layer, job = job_key.split(".", 1)
        config = load_job_config(layer, job)
        module = importlib.import_module(f"{layer}.{config['source']}")
        config["kafka_bootstrap_servers"] = kafka_bootstrap_servers
        config["schema_registry_url"] = schema_registry_url
        config["iceberg_table"] = f"{iceberg_catalog}.{layer}.{config['table']}"
        for key in ("source_table", "gold_table"):
            if key in config:
                config[key] = f"{iceberg_catalog}.{config[key]}"
        config["checkpoint_location"] = os.getenv(
            "CHECKPOINT_LOCATION", f"s3a://{bucket}/checkpoints/{env}/{layer}/{job}"
        )
        if "source_table" in config:
            wait_for_table(spark, config["source_table"])
        module.run(spark, config)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
