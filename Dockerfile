# ---- simulator ----
FROM python:3.11-slim AS simulator

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY simulator/main.py .

EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]

# ---- spark ----
FROM apache/spark:4.0.0-scala2.13-java17-python3-ubuntu AS spark

USER root

RUN pip install pyyaml requests

COPY jars.txt /tmp/jars.txt

RUN cd /opt/spark/jars && \
    grep -v '^$' /tmp/jars.txt | while read jar; do \
        org=$(echo "$jar" | cut -d: -f1); \
        artifact=$(echo "$jar" | cut -d: -f2); \
        version=$(echo "$jar" | cut -d: -f3); \
        org_path=$(echo "$org" | sed 's/\./\//g'); \
        url="https://repo1.maven.org/maven2/${org_path}/${artifact}/${version}/${artifact}-${version}.jar"; \
        echo "Downloading: $url"; \
        curl -fL -O "$url" || exit 1; \
    done

COPY spark /app

# ---- kconnect: Debezium 2.x + Confluent Avro converter (từ 2.0 image không kèm sẵn) ----
FROM alpine:3.20 AS avro-converter

ARG AVRO_CONVERTER_VERSION=7.8.0

RUN wget -q -O /tmp/avro.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip" && \
    unzip -q /tmp/avro.zip -d /tmp && \
    mv "/tmp/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}/lib" /avro-converter

FROM quay.io/debezium/connect:2.7.4.Final AS kconnect

# Mỗi thư mục con trong /kafka/connect là 1 plugin (classloader riêng)
COPY --from=avro-converter /avro-converter /kafka/connect/kafka-connect-avro-converter
