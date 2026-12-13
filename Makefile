GO ?= go
PROTOC ?= $(if $(shell command -v protoc 2>/dev/null),protoc,python3 -m grpc_tools.protoc)
LINTER_VERSION := 2.15.0
LINTER ?= $(if $(wildcard .bin/golangci-lint-$(LINTER_VERSION)),.bin/golangci-lint-$(LINTER_VERSION),golangci-lint)
GOOSE := $(GO) tool goose
DATABASE_URL ?=

.PHONY: build run test test-integration test-lab4-integration lint generate generate-proto migrate migrate-down clean

build:
	$(GO) build ./...

run:
	$(GO) run ./cmd/trip-service

test:
	$(GO) test -race -coverpkg=./internal/usecase/...,./internal/domain/... -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1

# Legacy PostgreSQL integration tests use DATABASE_URL. Never migrate it when
# Lab4's separate disposable test dependencies are being configured.
test-integration:
	@test -n "$(DATABASE_URL)" || { echo "DATABASE_URL is required" >&2; exit 1; }
	@test -z "$(LAB4_TEST_DATABASE_URL)$(LAB4_TEST_BROKER_BROKERS)" || { echo "use test-lab4-integration for isolated Kafka/PostgreSQL checks" >&2; exit 1; }
	@$(GOOSE) -dir migrations postgres "$(DATABASE_URL)" up
	$(GO) test -race -tags=integration -count=2 ./...

# Only the explicitly selected disposable PostgreSQL receives migrations.
test-lab4-integration:
	@test -n "$(LAB4_TEST_DATABASE_URL)" || { echo "LAB4_TEST_DATABASE_URL is required (disposable database only)" >&2; exit 1; }
	@test -n "$(LAB4_TEST_BROKER_BROKERS)" || { echo "LAB4_TEST_BROKER_BROKERS is required (isolated broker only)" >&2; exit 1; }
	@test -z "$(DATABASE_URL)" || test "$(DATABASE_URL)" != "$(LAB4_TEST_DATABASE_URL)" || { echo "Lab4 test database must differ from DATABASE_URL" >&2; exit 1; }
	@$(GOOSE) -dir migrations postgres "$(LAB4_TEST_DATABASE_URL)" up
	LAB4_TEST_DATABASE_URL="$(LAB4_TEST_DATABASE_URL)" LAB4_TEST_BROKER_BROKERS="$(LAB4_TEST_BROKER_BROKERS)" $(GO) test -race -tags=integration -count=2 ./internal/integration/lab4

lint:
	@$(LINTER) version | grep -q 'version $(LINTER_VERSION) ' || { echo 'golangci-lint $(LINTER_VERSION) is required (set LINTER to its path)' >&2; exit 1; }
	$(LINTER) run ./...

# Install protoc or grpcio-tools (Python fallback); override PROTOC as needed.
# Generator versions are pinned by go.mod; temporary executables never enter the tree.
generate-proto:
	@tmp_root=$$(cd "$${TMPDIR:-/tmp}" && pwd -P) || exit 1; \
	tools=$$(mktemp -d "$$tmp_root/tripgo-protoc.XXXXXXXX") || exit 1; \
	case "$$tools" in "$$tmp_root"/tripgo-protoc.*) ;; *) echo 'unsafe temporary directory' >&2; exit 1;; esac; \
	trap 'rm -rf "$$tools"' EXIT; \
	$(GO) build -o "$$tools/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go && \
	$(GO) build -o "$$tools/protoc-gen-go-grpc" google.golang.org/grpc/cmd/protoc-gen-go-grpc && \
	PATH="$$tools:$$PATH" $(PROTOC) -I contracts/proto \
	  --go_out=internal/generated --go_opt=paths=source_relative \
	  --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
	  contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

generate: generate-proto
	$(GO) tool oapi-codegen --config oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	$(GO) generate ./internal/usecase/... ./internal/transport/httpapi/... ./internal/storage/postgres/... ./internal/worker/... ./internal/gateway/push/... ./internal/container/... ./internal/grpc/... ./internal/infra/kafka/... ./internal/consumer/tripcommands/...

migrate:
	@test -n "$(DATABASE_URL)" || (echo "DATABASE_URL is required" >&2; exit 1)
	@$(GOOSE) -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	@test -n "$(DATABASE_URL)" || (echo "DATABASE_URL is required" >&2; exit 1)
	@$(GOOSE) -dir migrations postgres "$(DATABASE_URL)" down-to 0

clean:
	rm -rf bin coverage.out
