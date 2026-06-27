API_URL     ?= http://localhost:3001
EXECUTOR_API_TOKEN ?= e2e-test-token
TEST_DB_URL ?= postgres://trade_executor:secret@localhost:5433/trade_executor_test

.PHONY: deps up down test

deps:
	go mod tidy

up:
	docker compose -f docker-compose.test.yml up -d --build --wait

down:
	docker compose -f docker-compose.test.yml down -v

test: deps up
	API_URL=$(API_URL) EXECUTOR_API_TOKEN=$(EXECUTOR_API_TOKEN) TEST_DB_URL=$(TEST_DB_URL) \
	go test ./tests/... -v -count=1 -timeout 120s; \
	EXIT=$$?; \
	$(MAKE) down; \
	exit $$EXIT
