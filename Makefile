.PHONY: run test test-race lint build up down load

run:            ## run the gateway locally with mock providers (no deps)
	go run ./cmd/gateway -config config.dev.yaml

test:
	go test ./...

test-race:
	go test -race ./...

lint:
	gofmt -l . && go vet ./...

build:
	go build -o bin/ ./cmd/...

up:             ## full stack: nginx + 2 gateways + redis + usage-worker + prometheus + grafana
	docker compose up --build -d

down:
	docker compose down

load:           ## 200 concurrent streaming clients for 30s
	go run ./cmd/loadgen -c 200 -d 30s -stream
