.PHONY: help test test-coverage lint fmt vet examples clean docker-up docker-down

# Default target
help:
	@echo "Available targets:"
	@echo "  test           - Run tests"
	@echo "  test-coverage  - Run tests with coverage report"
	@echo "  lint           - Run linters"
	@echo "  fmt            - Format code"
	@echo "  vet            - Run go vet"
	@echo "  examples       - Build all examples"
	@echo "  clean          - Clean build artifacts"
	@echo "  docker-up      - Start RabbitMQ in Docker"
	@echo "  docker-down    - Stop RabbitMQ Docker container"

# Run tests
test:
	@echo "Running tests..."
	go test -v -race ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	go test -v -race -coverprofile=coverage.out -covermode=atomic ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Run linters (requires golangci-lint)
lint:
	@echo "Running linters..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not found. Install it from https://golangci-lint.run/"; \
	fi

# Format code
fmt:
	@echo "Formatting code..."
	go fmt ./...

# Run go vet
vet:
	@echo "Running go vet..."
	go vet ./...

# Build all examples
examples:
	@echo "Building examples..."
	@cd examples/basic && go build -o basic .
	@cd examples/dlq && go build -o dlq .
	@cd examples/topic && go build -o topic .
	@cd examples/fanout && go build -o fanout .
	@echo "Examples built successfully"

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	rm -f coverage.out coverage.html
	rm -f examples/basic/basic
	rm -f examples/dlq/dlq
	rm -f examples/topic/topic
	rm -f examples/fanout/fanout
	@echo "Clean complete"

# Start RabbitMQ in Docker
docker-up:
	@echo "Starting RabbitMQ..."
	docker run -d --name rmq-dev \
		-p 5672:5672 \
		-p 15672:15672 \
		rabbitmq:3-management
	@echo "RabbitMQ started at localhost:5672"
	@echo "Management UI at http://localhost:15672 (guest/guest)"

# Stop RabbitMQ Docker container
docker-down:
	@echo "Stopping RabbitMQ..."
	docker stop rmq-dev || true
	docker rm rmq-dev || true
	@echo "RabbitMQ stopped"

# Run all checks (fmt, vet, lint, test)
check: fmt vet lint test
	@echo "All checks passed!"
