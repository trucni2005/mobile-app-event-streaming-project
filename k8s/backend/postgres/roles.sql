-- User riêng cho từng app, quyền tối thiểu.
-- Chạy SAU init.sql (cần bảng mobile_app.subscription). Trong /docker-entrypoint-initdb.d
-- file chạy theo thứ tự tên: init.sql < roles.sql.
-- Password đọc từ env của container postgres (\getenv cần psql >= 15).

\getenv simulator_user PG_USER
\getenv simulator_password PG_PASSWORD
\getenv debezium_user PG_DEBEZIUM_USER
\getenv debezium_password PG_DEBEZIUM_PASSWORD

-- simulator: tạo gói và cập nhật trạng thái gói (SELECT để quét gói tới hạn), không xoá
CREATE ROLE :"simulator_user" LOGIN PASSWORD :'simulator_password';
GRANT USAGE ON SCHEMA mobile_app TO :"simulator_user";
GRANT SELECT, INSERT, UPDATE ON mobile_app.subscription TO :"simulator_user";
GRANT USAGE ON SEQUENCE mobile_app.subscription_id_seq TO :"simulator_user"; -- cho cột SERIAL

-- debezium: đọc WAL (REPLICATION) + SELECT để snapshot
CREATE ROLE :"debezium_user" LOGIN REPLICATION PASSWORD :'debezium_password';
GRANT USAGE ON SCHEMA mobile_app TO :"debezium_user";
GRANT SELECT ON mobile_app.subscription TO :"debezium_user";

-- heartbeat: debezium định kỳ UPDATE bảng này (heartbeat.action.query) để luôn có LSN mới mà confirm,
-- kể cả khi mobile_app.subscription im lặng -> slot vẫn tiến, WAL không dồn.
-- 1 dòng duy nhất; cần PK vì bảng nằm trong publication (UPDATE cần replica identity).
CREATE TABLE mobile_app.debezium_heartbeat (
    id INT PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL
);
INSERT INTO mobile_app.debezium_heartbeat VALUES (1, now());
GRANT UPDATE (ts) ON mobile_app.debezium_heartbeat TO :"debezium_user"; -- query không có WHERE nên không cần SELECT

-- debezium không phải owner bảng nên không tự tạo được publication -> tạo sẵn
CREATE PUBLICATION dbz_publication FOR TABLE mobile_app.subscription, mobile_app.debezium_heartbeat;
