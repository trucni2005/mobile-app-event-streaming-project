# KPI theo ngày, app, quốc gia, network mang user về: install và doanh thu quảng cáo.
# Doanh thu tính theo network của install -> so được network nào mang về user kiếm nhiều tiền.


def create_table(spark, gold_table):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {gold_table} (
            event_date date,
            store_id string,
            app_name string,
            platform string,
            country string,
            network_name string,
            installs bigint,
            ad_impressions double,
            ad_revenue double
        )
        USING iceberg
        PARTITIONED BY (event_date)
    """)


def refresh(spark, silver_table, gold_table, dates_sql):
    # Tính lại đủ các ngày vừa có event mới (kể cả event đến muộn của ngày cũ),
    # ghi đè đúng partition các ngày đó, các ngày khác giữ nguyên
    spark.sql(f"""
        SELECT
            event_date, store_id, app_name, platform, country, network_name,
            count_if(activity_kind = 'install') AS installs,
            coalesce(sum(ad_impressions_count), 0) AS ad_impressions,
            coalesce(sum(CASE WHEN activity_kind = 'ad_revenue' THEN reporting_revenue END), 0) AS ad_revenue
        FROM {silver_table}
        WHERE event_date IN ({dates_sql})
        GROUP BY event_date, store_id, app_name, platform, country, network_name
    """).writeTo(gold_table).overwritePartitions()
