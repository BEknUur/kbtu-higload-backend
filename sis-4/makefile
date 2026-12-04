.PHONY: up down clean psql migrate revision seed rest proto grpc certs rest-tls test bench relay consumer cache-stats events k8s-up k8s-image k8s-deploy k8s-seed k8s-status k8s-down

COUNT ?= 10000

up:
	docker compose up -d --wait

down:
	docker compose down

clean:
	docker compose down -v

psql:
	docker compose exec postgres psql -U catalog -d catalog

migrate:
	uv run alembic upgrade head

revision:
	uv run alembic revision --autogenerate -m "$(m)"

seed:
	docker compose exec -T postgres psql -U catalog -d catalog -v ON_ERROR_STOP=1 -v count=$(COUNT) < seed.sql
rest:
	uv run hypercorn app.api.rest:app --bind 127.0.0.1:8000 --reload

proto:
	uv run python -m grpc_tools.protoc -Iapp/api=proto --python_out=. --pyi_out=. --grpc_python_out=. proto/catalog.proto

grpc:
	uv run python -m app.api.grpc_server

certs:
	mkdir -p certs
	openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
		-keyout certs/key.pem -out certs/cert.pem -subj "/CN=localhost" \
		-addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

rest-tls:
	uv run hypercorn --config hypercorn.toml app.api.rest:app

test:
	uv run pytest -q

bench:
	uv run python bench.py

relay:
	uv run python -m app.workers.outbox_relay

consumer:
	uv run python -m app.workers.event_consumer

cache-stats:
	docker compose exec redis redis-cli INFO stats | grep -E "keyspace_(hits|misses)"

events:
	docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group catalog-cache-search

CLUSTER = sis4
K = kubectl -n catalog
METRICS_SERVER = https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml

k8s-up:
	kind create cluster --name $(CLUSTER) --config k8s/kind.yaml
	kubectl apply -f $(METRICS_SERVER)
	# kind kubelets have self-signed certificates
	kubectl -n kube-system patch deployment metrics-server --type=json \
		-p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
	$(MAKE) k8s-image k8s-deploy

k8s-image:
	docker build -t catalog:dev .
	kind load docker-image catalog:dev --name $(CLUSTER)

k8s-deploy:
	kubectl apply -f k8s/infra.yaml
	$(K) rollout status statefulset/postgres statefulset/kafka deployment/redis --timeout=300s
	$(K) delete job migrate --ignore-not-found
	kubectl apply -f k8s/app.yaml
	$(K) wait --for=condition=complete job/migrate --timeout=180s
	$(K) rollout restart deployment
	$(K) rollout status deployment --timeout=180s

k8s-seed:
	$(K) exec -i postgres-0 -- psql -U catalog -d catalog -v ON_ERROR_STOP=1 -v count=$(COUNT) < seed.sql

k8s-status:
	$(K) get hpa,pods -o wide
	$(K) top pods

k8s-down:
	kind delete cluster --name $(CLUSTER)
