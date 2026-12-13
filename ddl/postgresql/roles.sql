-- User riêng cho từng app, quyền tối thiểu.
-- Chạy SAU init.sql (cần bảng mobile_app.event). Trong /docker-entrypoint-initdb.d
-- file chạy theo thứ tự tên: init.sql < roles.sql.
-- Password đọc từ env của container postgres (\getenv cần psql >= 15).

\getenv simulator_password PG_PASSWORD
\getenv debezium_password PG_DEBEZIUM_PASSWORD

-- simulator: chỉ được ghi vào bảng event
CREATE ROLE simulator_app LOGIN PASSWORD :'simulator_password';
GRANT USAGE ON SCHEMA mobile_app TO simulator_app;
GRANT INSERT ON mobile_app.event TO simulator_app;
GRANT SELECT (id) ON mobile_app.event TO simulator_app;           -- cho INSERT ... RETURNING id
GRANT USAGE ON SEQUENCE mobile_app.event_id_seq TO simulator_app; -- cho cột SERIAL

-- debezium: đọc WAL (REPLICATION) + SELECT để snapshot
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';
GRANT USAGE ON SCHEMA mobile_app TO debezium;
GRANT SELECT ON mobile_app.event TO debezium;

-- debezium không phải owner bảng nên không tự tạo được publication -> tạo sẵn
CREATE PUBLICATION dbz_publication FOR TABLE mobile_app.event;
