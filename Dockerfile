FROM golang:1.26-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/relay-api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/relay-worker ./cmd/worker

FROM alpine:3.21

RUN adduser -D -H -s /sbin/nologin relay
USER relay

COPY --from=builder /out/relay-api /usr/local/bin/relay-api
COPY --from=builder /out/relay-worker /usr/local/bin/relay-worker

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/relay-api"]
