.PHONY: all build test lint run-api run-consumer run-generator ml-train ml-eval bench docker-up docker-down clean

all: build test

build:
	mkdir -p bin
	go build -o bin/clickguard-api ./cmd/api
	go build -o bin/clickguard-consumer ./cmd/consumer
	go build -o bin/clickguard-generator ./cmd/generator

test:
	go test -v -race -cover ./...

lint:
	go vet ./...

run-api:
	go run cmd/api/main.go

run-consumer:
	go run cmd/consumer/main.go

run-generator:
	go run cmd/generator/main.go --mode=stream --url=http://localhost:8080/v1/events --rps=300

ml-train:
	.venv/bin/python ml/train.py

ml-eval:
	PYTHONPATH=. .venv/bin/python evals/evaluate.py

bench:
	go run benchmarks/load_bench.go --concurrency=50 --requests=25000

bench-batch:
	go run benchmarks/load_bench.go --concurrency=50 --requests=10000 --batch=10

docker-up:
	docker compose up -d

docker-down:
	docker compose down -v

clean:
	rm -rf bin/ ml/data/*.jsonl ml/models/*.joblib
