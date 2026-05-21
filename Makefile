.PHONY: test-unit test-integration test-e2e up down build

test-unit:
	pytest tests/unit -v

test-integration:
	RUN_INTEGRATION_TESTS=1 pytest tests/integration -v -m integration

test-e2e:
	RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e

up:
	docker compose -f docker/docker-compose.yml up -d

down:
	docker compose -f docker/docker-compose.yml down

build:
	docker compose -f docker/docker-compose.yml build
