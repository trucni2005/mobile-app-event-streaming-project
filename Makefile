-include .env

.PHONY: spark-submit aws-secrets simulator-push kconnect-push spark-push

# Lệnh đơn giản (apply, scale, logs, terraform) gõ trực tiếp, xem mục Setup trong README.md

# Code Spark nằm trong image: push tag mới lên GHCR, đổi tag trong manifest spark rồi apply lại
# Vd: make spark-submit TAG=0.1.1
spark-submit: spark-push
	sed -i 's#$(SPARK_IMAGE):[^ ]*#$(SPARK_IMAGE):$(TAG)#' k8s/lakehouse/spark/*-deployment.yaml
	kubectl apply -k k8s/lakehouse

# Ghi access key từ output Terraform (infra/) vào secret của lakehouse lane
TF = terraform -chdir=infra

aws-secrets:
	@mkdir -p k8s/lakehouse/secrets
	@umask 077 && { \
		echo "AWS_ACCESS_KEY_ID=$$($(TF) output -raw access_key_id)"; \
		echo "AWS_SECRET_ACCESS_KEY=$$($(TF) output -raw secret_access_key)"; \
		echo "AWS_REGION=$$($(TF) output -raw region)"; \
		echo "LAKEHOUSE_BUCKET=$$($(TF) output -raw bucket)"; \
	} > k8s/lakehouse/secrets/aws.env
	@echo "Đã ghi k8s/lakehouse/secrets/aws.env"

# ---------- IMAGE GHCR (simulator, kconnect, spark) ----------
# Package để public nên k8s pull không cần imagePullSecret; push vẫn cần GHCR_PUSH_TOKEN
# Build + push image simulator lên GHCR: make simulator-push TAG=0.1.0
SIMULATOR_IMAGE = ghcr.io/$(GHCR_USER)/simulator

simulator-push:
	@test -n "$(TAG)" || (echo "Thiếu TAG, vd: make simulator-push TAG=0.1.0" && exit 1)
	@printf '%s' "$(GHCR_PUSH_TOKEN)" | docker login ghcr.io -u $(GHCR_USER) --password-stdin
	docker build -t $(SIMULATOR_IMAGE):$(TAG) --target simulator .
	docker push $(SIMULATOR_IMAGE):$(TAG)

# Build + push image kconnect lên GHCR: make kconnect-push TAG=0.1.0
KCONNECT_IMAGE = ghcr.io/$(GHCR_USER)/kconnect

kconnect-push:
	@test -n "$(TAG)" || (echo "Thiếu TAG, vd: make kconnect-push TAG=0.1.0" && exit 1)
	@printf '%s' "$(GHCR_PUSH_TOKEN)" | docker login ghcr.io -u $(GHCR_USER) --password-stdin
	docker build -t $(KCONNECT_IMAGE):$(TAG) --target kconnect .
	docker push $(KCONNECT_IMAGE):$(TAG)

# Build + push image spark lên GHCR: make spark-push TAG=0.1.0
SPARK_IMAGE = ghcr.io/$(GHCR_USER)/spark

spark-push:
	@test -n "$(TAG)" || (echo "Thiếu TAG, vd: make spark-push TAG=0.1.0" && exit 1)
	@printf '%s' "$(GHCR_PUSH_TOKEN)" | docker login ghcr.io -u $(GHCR_USER) --password-stdin
	docker build -t $(SPARK_IMAGE):$(TAG) --target spark .
	docker push $(SPARK_IMAGE):$(TAG)
