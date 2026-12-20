.PHONY: infra-up infra-down run build test vet fmt tidy migrate-up migrate-down

infra-up:
	docker compose up -d

infra-down:
	docker compose down

run:
	go run ./cmd/api

build:
	go build -o bin/relay-api ./cmd/api

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy

migrate-up:
	goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	goose -dir migrations postgres "$$DATABASE_URL" down
