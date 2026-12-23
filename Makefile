.PHONY: check-go infra-up infra-down run run-worker run-scheduler build build-worker build-scheduler build-backup test vet fmt tidy migrate-up migrate-down

check-go:
	@./scripts/check-go-version.sh

infra-up:
	docker compose up -d

infra-down:
	docker compose down

run: check-go
	go run ./cmd/api

run-worker: check-go
	go run ./cmd/worker

run-scheduler: check-go
	go run ./cmd/scheduler

build: check-go
	go build -o bin/relay-api ./cmd/api

build-worker: check-go
	go build -o bin/relay-worker ./cmd/worker

build-scheduler: check-go
	go build -o bin/relay-scheduler ./cmd/scheduler

build-backup: check-go
	go build -o bin/relay-backup ./cmd/relay-backup

test: check-go
	go test -race ./...

vet: check-go
	go vet ./...

fmt: check-go
	gofmt -w .

tidy: check-go
	go mod tidy

migrate-up:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	goose -dir migrations postgres "$$DATABASE_URL" down
