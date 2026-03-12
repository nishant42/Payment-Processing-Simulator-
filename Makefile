.PHONY: all build run test clean docker-up docker-down

all: build

docker-up:
	docker compose up -d

docker-down:
	docker compose down -v

build:
	go build -o bin/simulator cmd/simulator/main.go

run: build
	./bin/simulator

test:
	go test -v ./...

deps:
	go mod tidy

dash:
	source ui/venv/bin/activate && python -m streamlit run ui/dashboard.py
