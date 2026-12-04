.PHONY: up down clean psql migrate revision seed rest proto grpc certs rest-tls test bench relay consumer cache-stats events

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
