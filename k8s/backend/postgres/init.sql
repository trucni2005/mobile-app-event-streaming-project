CREATE SCHEMA IF NOT EXISTS mobile_app;

-- Trạng thái hiện tại của từng gói, 1 dòng / gói. Simulator INSERT khi mua, UPDATE khi renew/huỷ/trừ tiền lỗi.
-- Log event (install, ad_revenue) không nằm ở đây: simulator gửi thẳng vào Kafka.
CREATE TABLE mobile_app.subscription (
    id SERIAL PRIMARY KEY,
    original_transaction_id VARCHAR(255) NOT NULL UNIQUE, -- id của store, giữ nguyên qua các lần renew
    adid VARCHAR(255) NOT NULL,
    app_token VARCHAR(255) NOT NULL,
    store_id VARCHAR(255) NOT NULL,
    platform VARCHAR(50) NOT NULL,
    product_id VARCHAR(255) NOT NULL,
    sales_region VARCHAR(255),
    price NUMERIC(18, 6) NOT NULL,
    currency VARCHAR(10) NOT NULL,
    -- active: còn quyền dùng; billing_retry: hết kỳ, store đang thử trừ tiền lại; expired: hết hạn
    status VARCHAR(20) NOT NULL CHECK (status IN ('active', 'billing_retry', 'expired')),
    auto_renew BOOLEAN NOT NULL,       -- huỷ = false, gói vẫn active tới expires_at
    renewal_count INT NOT NULL DEFAULT 0,
    purchased_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,   -- hết kỳ đã trả tiền
    cancelled_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL
);

-- Simulator quét các gói tới hạn mỗi vòng; gói expired không bao giờ đổi nữa nên bỏ khỏi index
CREATE INDEX subscription_expires_at_idx ON mobile_app.subscription (expires_at) WHERE status <> 'expired';

-- Không đặt REPLICA IDENTITY FULL: chỉ có UPDATE, không DELETE, và SMT unwrap của Debezium
-- chỉ giữ ảnh "after" -> replica identity mặc định (PK) là đủ.
