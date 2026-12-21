.PHONY: infra-up infra-down run run-worker run-scheduler build build-worker build-scheduler test vet fmt tidy migrate-up migrate-down

infra-up:
	docker compose up -d

infra-down:
	docker compose down

run:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

run-scheduler:
	go run ./cmd/scheduler

build:
	go build -o bin/relay-api ./cmd/api

build-worker:
	go build -o bin/relay-worker ./cmd/worker

build-scheduler:
	go build -o bin/relay-scheduler ./cmd/scheduler

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy

migrate-up:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	goose -dir migrations postgres "$$DATABASE_URL" down
