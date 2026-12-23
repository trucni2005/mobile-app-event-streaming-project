-include .env

.PHONY: backend-up backend-down streaming-up streaming-down lakehouse-up lakehouse-down down build spark-submit ps logs restart connector-status simulator-push ghcr-pull-secret tf-init tf-plan tf-apply tf-destroy aws-secrets

BE     = kubectl -n backend
STREAM = kubectl -n streaming
LAKE   = kubectl -n lakehouse

# ---------- BACKEND LANE ----------
backend-up:
	kubectl apply -k k8s/backend

# Tắt pod, giữ dữ liệu (PVC). Không dùng `kubectl delete -k`: xoá luôn namespace và PVC.
backend-down:
	$(BE) scale deploy,sts --all --replicas=0

# ---------- STREAMING LANE ----------
streaming-up:
	kubectl apply -k k8s/streaming

streaming-down:
	$(STREAM) scale deploy,sts --all --replicas=0

connector-status:
	@$(STREAM) exec deploy/kconnect -- curl -s localhost:8083/connectors/streaming-connector/status

# ---------- LAKEHOUSE LANE ----------
lakehouse-up:
	kubectl apply -k k8s/lakehouse

lakehouse-down:
	$(LAKE) scale deploy,sts --all --replicas=0

# Code Spark nằm trong image: build lại, nạp vào minikube rồi chạy lại driver
spark-submit:
	docker build -t spark:dev --target spark .
	minikube image load spark:dev
	$(LAKE) rollout restart deploy/spark-streaming

# ---------- AWS (TERRAFORM) ----------
# S3 + Glue cho lakehouse lane. Cần credentials AWS trên máy trước (aws login / aws configure).
TF = terraform -chdir=infra

tf-init:
	$(TF) init

tf-plan:
	$(TF) plan

tf-apply:
	$(TF) apply

# Xoá bucket (kể cả dữ liệu), Glue database, IAM user
tf-destroy:
	$(TF) destroy

# Ghi access key từ output Terraform vào secret của lakehouse lane, rồi make lakehouse-up
aws-secrets:
	@mkdir -p k8s/lakehouse/secrets
	@umask 077 && { \
		echo "AWS_ACCESS_KEY_ID=$$($(TF) output -raw access_key_id)"; \
		echo "AWS_SECRET_ACCESS_KEY=$$($(TF) output -raw secret_access_key)"; \
		echo "AWS_REGION=$$($(TF) output -raw region)"; \
		echo "LAKEHOUSE_BUCKET=$$($(TF) output -raw bucket)"; \
	} > k8s/lakehouse/secrets/aws.env
	@echo "Đã ghi k8s/lakehouse/secrets/aws.env"

# ---------- CẢ 3 LANE ----------
down: lakehouse-down streaming-down backend-down

# Image tự build, cần nạp lại mỗi khi tạo mới cluster minikube (simulator pull từ GHCR)
build:
	docker build -t kconnect:dev --target kconnect .
	docker build -t spark:dev --target spark .
	minikube image load kconnect:dev
	minikube image load spark:dev

ps:
	@$(BE) get pods
	@$(STREAM) get pods
	@$(LAKE) get pods

# SERVICE = nhãn app của pod, tự chọn namespace. Vd: make logs SERVICE=kafka
NS = $(if $(filter $(SERVICE),postgres simulator),backend,$(if $(filter $(SERVICE),kafka kconnect schema-registry kafka-ui),streaming,lakehouse))

logs:
	@test -n "$(SERVICE)" || (echo "Thiếu SERVICE, vd: make logs SERVICE=kafka" && exit 1)
	kubectl -n $(NS) logs -f -l app=$(SERVICE) --tail=50 --prefix

# Xoá pod, Deployment/StatefulSet tự tạo lại
restart:
	@test -n "$(SERVICE)" || (echo "Thiếu SERVICE, vd: make restart SERVICE=trino" && exit 1)
	kubectl -n $(NS) delete pod -l app=$(SERVICE)

# ---------- IMAGE SIMULATOR (GHCR) ----------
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
