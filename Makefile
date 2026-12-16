-include .env

BE   = docker compose -p backend -f docker-compose.backend.yml
DATA = docker compose -p data -f docker-compose.data.yml

# Network chung giữa 2 lane (postgres <-> kconnect/Debezium)
network:
	docker network inspect contract-net >/dev/null 2>&1 || docker network create contract-net

# ---------- BACKEND LANE ----------
backend-up: network postgres-up simulator-up

backend-down:
	$(BE) down

postgres-up: network
	$(BE) up -d postgres
	sleep 5

simulator-up:
	$(BE) up -d simulator

# Build + push image simulator lên GHCR: make simulator-push TAG=0.1.0
SIMULATOR_IMAGE = ghcr.io/$(GHCR_USER)/simulator

simulator-push:
	@test -n "$(TAG)" || (echo "Thiếu TAG, vd: make simulator-push TAG=0.1.0" && exit 1)
	@printf '%s' "$(GHCR_PUSH_TOKEN)" | docker login ghcr.io -u $(GHCR_USER) --password-stdin
	docker build -t $(SIMULATOR_IMAGE):$(TAG) --target simulator .
	docker push $(SIMULATOR_IMAGE):$(TAG)

# imagePullSecret cho k8s pull image từ GHCR (token chỉ cần read:packages)
# dry-run | apply: chạy lại nhiều lần không lỗi "already exists", đổi token thì cập nhật
ghcr-pull-secret:
	@kubectl -n backend create secret docker-registry ghcr-pull \
		--docker-server=ghcr.io \
		--docker-username=$(GHCR_USER) \
		--docker-password="$(GHCR_PULL_TOKEN)" \
		--dry-run=client -o yaml | kubectl apply -f -

# ---------- DATA LANE ----------
kafka-up: network
	mkdir -p kafka-cluster-volumes/kafka1/data kafka-cluster-volumes/kafka2/data kafka-cluster-volumes/kafka3/data
	docker run --rm -v $(CURDIR)/kafka-cluster-volumes:/data alpine chown -R 1000:1000 /data
	sleep 5
	$(DATA) up -d kafka1 kafka2 kafka3
	sleep 10
	$(DATA) up -d kconnect schema-registry
	sleep 10
	$(DATA) up -d kafka-ui

register-schema:
	jq -n --rawfile schema schema/mobile-app-event.avsc '{"schema": $$schema}' | \
	curl -X POST \
	  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
	  --data @- \
	  http://localhost:8081/subjects/mobile_app.event-value/versions

# Compatibility NONE cho subject của topic CDC: Postgres đổi schema kiểu gì Debezium cũng đăng ký được,
# bronze nhận hết (cast string). Chạy trước register-connector.
schema-compat:
	curl -X PUT \
	  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
	  --data '{"compatibility": "NONE"}' \
	  http://localhost:8081/config/mobile-app-dbserver.mobile_app.event-value

register-connector:
	curl -X POST http://localhost:8083/connectors \
		-H "Content-Type: application/json" \
		-d '{"name": "streaming-connector", "config": {"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres", "database.port": "5432", "database.user": "$(PG_DEBEZIUM_USER)", "database.password": "$(PG_DEBEZIUM_PASSWORD)", "database.dbname": "postgres", "topic.prefix": "mobile-app-dbserver", "schema.name.adjustment.mode": "avro","slot.name": "debezium", "plugin.name": "pgoutput", "publication.autocreate.mode": "disabled", "table.include.list": "mobile_app.event", "value.converter": "io.confluent.connect.avro.AvroConverter", "value.converter.schema.registry.url": "http://schema-registry:8081", "value.converter.schemas.enable": "true", "value.subject.name.strategy": "io.confluent.kafka.connect.avro.AvroValueSubjectNameStrategy", "key.converter": "org.apache.kafka.connect.storage.StringConverter", "transforms": "unwrap", "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState", "transforms.unwrap.delete.tombstone.handling.mode": "rewrite","transforms.unwrap.add.fields": "op,lsn,source.ts_ms,ts_ms"}}'

data-up: network kafka-up minio-up spark-up

data-down:
	$(DATA) down

minio-up:
	$(DATA) up -d minio minio-init tooling-db iceberg-rest

spark-up: network
	$(DATA) up -d spark-master spark-worker-1 spark-worker-2
	$(DATA) exec \
		-e ENV=$(ENV) \
		-e AWS_ACCESS_KEY_ID=$(AWS_ACCESS_KEY_ID) \
		-e AWS_SECRET_ACCESS_KEY=$(AWS_SECRET_ACCESS_KEY) \
		-e S3_ENDPOINT=$(S3_ENDPOINT) \
		spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		/app/spark_builder.py

trino-up:
	$(DATA) up -d trino

metabase-up:
	$(DATA) up -d metabase
	
# ---------- CẢ 2 LANE ----------
down: data-down backend-down

build:
	$(BE) build
	$(DATA) build

restart:
	$(BE) restart
	$(DATA) restart

# make logs SERVICE=kafka1 -> tự chọn lane chứa service đó
logs:
	@if $(BE) config --services | grep -qx '$(SERVICE)'; then $(BE) logs -f $(SERVICE); else $(DATA) logs -f $(SERVICE); fi

ps:
	$(BE) ps
	$(DATA) ps

spark-submit:
	$(DATA) exec \
		-e ENV=$(ENV) \
		-e AWS_ACCESS_KEY_ID=$(AWS_ACCESS_KEY_ID) \
		-e AWS_SECRET_ACCESS_KEY=$(AWS_SECRET_ACCESS_KEY) \
		-e S3_ENDPOINT=$(S3_ENDPOINT) \
		spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		/app/spark_builder.py

connector-status:
	curl http://localhost:8083/connectors/streaming-connector/status
