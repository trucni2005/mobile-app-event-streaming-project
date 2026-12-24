# Ảnh chụp hiện tại của subscription: số gói theo trạng thái và MRR (doanh thu định kỳ quy về 1 tháng).
# Bảng nhỏ (vài dòng / product x status) nên mỗi lần tính lại toàn bộ.

# Hệ số quy giá 1 kỳ về 1 tháng
MONTHLY_FACTOR = {
    "sub_weekly": 52 / 12,
    "sub_monthly": 1,
    "sub_yearly": 1 / 12,
}


def refresh(spark, silver_table, gold_table):
    factor_sql = " ".join(f"WHEN '{product}' THEN {factor}" for product, factor in MONTHLY_FACTOR.items())
    # MRR chỉ tính gói active (kể cả đã tắt auto-renew, vì vẫn đã trả tiền tới expires_at).
    # billing_retry chưa trả tiền kỳ này -> không tính
    spark.sql(f"""
        SELECT
            product_id,
            status,
            count(*) AS subscriptions,
            count_if(auto_renew) AS auto_renew_on,
            CAST(coalesce(sum(CASE WHEN status = 'active' THEN price * CASE product_id {factor_sql} END END), 0)
                 AS decimal(18, 2)) AS mrr,
            current_timestamp() AS as_of
        FROM {silver_table}
        GROUP BY product_id, status
    """).writeTo(gold_table).createOrReplace()
