-- Chạy bằng POSTGRES_USER khi PVC còn trống. DB của Metabase (POSTGRES_DB) image tự tạo.
-- DB riêng cho Iceberg REST catalog (JdbcCatalog tự tạo bảng bên trong khi khởi động)
CREATE DATABASE iceberg_catalog;
