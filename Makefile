GOLANGCI_LINT_VERSION ?= v2.14.0
LOCALBIN ?= $(CURDIR)/bin
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint

# The test database. `make test-db` starts one in Docker on this port.
TEST_DB_PORT ?= 55432
TEST_DB_IMAGE ?= postgres:17
TEST_DB_NAME ?= orka-storage-postgres-test
ORKA_STORAGE_POSTGRES_TEST_DSN ?= postgres://postgres:postgres@127.0.0.1:$(TEST_DB_PORT)/postgres?sslmode=disable
export ORKA_STORAGE_POSTGRES_TEST_DSN

.PHONY: all
all: build test lint

.PHONY: build
build: ## Build every package, and the adapter into bin/
	go build ./...
	go build -o $(LOCALBIN)/orka-storage-postgres ./cmd/orka-storage-postgres

.PHONY: generate
generate: ## Regenerate the stubs of unported contract methods
	go generate ./...

.PHONY: verify-generated
verify-generated: generate ## Fail if generated files are out of date
	git diff --exit-code -- internal/pgstore/zz_generated.unimplemented.go

.PHONY: test
test: ## Run the tests against $(ORKA_STORAGE_POSTGRES_TEST_DSN)
	go test -race -timeout 18m ./...

.PHONY: test-db
test-db: ## Start a PostgreSQL test database in Docker
	docker run -d --rm --name $(TEST_DB_NAME) -p 127.0.0.1:$(TEST_DB_PORT):5432 \
		-e POSTGRES_PASSWORD=postgres $(TEST_DB_IMAGE) -c max_connections=300

.PHONY: test-db-stop
test-db-stop: ## Stop the test database
	docker stop $(TEST_DB_NAME)

.PHONY: lint
lint: $(GOLANGCI_LINT) ## Run golangci-lint
	$(GOLANGCI_LINT) run ./...

$(GOLANGCI_LINT):
	GOBIN=$(LOCALBIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: help
help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-18s %s\n", $$1, $$2}'
