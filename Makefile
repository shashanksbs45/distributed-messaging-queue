# =============================================================================
# Distributed Messaging Queue — Makefile
#
# Usage: make <target>
# Run `make help` to list all available targets.
# =============================================================================

# --- Variables ----------------------------------------------------------------

# Module path from go.mod (update once go.mod is created)
MODULE := github.com/yourusername/distributed-messaging-queue

# Binary output directory
BIN_DIR := bin

# Image registry prefix and version tag
REGISTRY  := dmq
VERSION   ?= dev

# Containerfile paths (one per service)
CONTAINERFILE_FRONTEND := deployments/podman/Containerfile.frontend
CONTAINERFILE_METADATA := deployments/podman/Containerfile.metadata
CONTAINERFILE_BROKER   := deployments/podman/Containerfile.broker

# Helm chart path
HELM_CHART     := deployments/helm/dmq
HELM_RELEASE   := dmq
HELM_NAMESPACE := dmq

# Database migration source (path passed to golang-migrate)
MIGRATIONS_PATH := internal/metadata/storage/postgres/migrations
DB_DSN          ?= postgres://dmq:secret@localhost:5432/dmq?sslmode=disable

# Go build flags
GOFLAGS := -trimpath
LDFLAGS := -ldflags "-s -w -X main.version=$(VERSION)"

# --- Default target -----------------------------------------------------------

.DEFAULT_GOAL := help

# --- Help (self-documenting) --------------------------------------------------

# Print all targets annotated with ## comments
.PHONY: help
help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}' \
		| sort

# --- Build --------------------------------------------------------------------

.PHONY: build
build: build-frontend build-metadata build-broker ## Build all three service binaries into bin/

.PHONY: build-frontend
build-frontend: ## Build the frontend service binary → bin/frontend
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) $(LDFLAGS) -o $(BIN_DIR)/frontend ./cmd/frontend

.PHONY: build-metadata
build-metadata: ## Build the metadata service binary → bin/metadata
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) $(LDFLAGS) -o $(BIN_DIR)/metadata ./cmd/metadata

.PHONY: build-broker
build-broker: ## Build the broker node binary → bin/broker
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) $(LDFLAGS) -o $(BIN_DIR)/broker ./cmd/broker

# --- Lint ---------------------------------------------------------------------

.PHONY: lint
lint: ## Run golangci-lint across all packages
	golangci-lint run ./...

.PHONY: lint-fix
lint-fix: ## Run golangci-lint with --fix to auto-correct fixable issues
	golangci-lint run --fix ./...

# --- Test ---------------------------------------------------------------------

.PHONY: test
test: ## Run all unit tests
	go test ./...

.PHONY: test-race
test-race: ## Run all tests with the race detector enabled
	go test -race ./...

.PHONY: test-cover
test-cover: ## Run tests and generate a coverage report (coverage.out)
	go test -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

# --- Container Images (Podman) ------------------------------------------------

.PHONY: image
image: image-frontend image-metadata image-broker ## Build all three container images with Podman

.PHONY: image-frontend
image-frontend: ## Build the frontend container image → dmq/frontend:$(VERSION)
	podman build \
		--file $(CONTAINERFILE_FRONTEND) \
		--tag $(REGISTRY)/frontend:$(VERSION) \
		.

.PHONY: image-metadata
image-metadata: ## Build the metadata service container image → dmq/metadata:$(VERSION)
	podman build \
		--file $(CONTAINERFILE_METADATA) \
		--tag $(REGISTRY)/metadata:$(VERSION) \
		.

.PHONY: image-broker
image-broker: ## Build the broker node container image → dmq/broker:$(VERSION)
	podman build \
		--file $(CONTAINERFILE_BROKER) \
		--tag $(REGISTRY)/broker:$(VERSION) \
		.

.PHONY: push
push: ## Push all images to the configured registry (set REGISTRY=your.registry/project)
	podman push $(REGISTRY)/frontend:$(VERSION)
	podman push $(REGISTRY)/metadata:$(VERSION)
	podman push $(REGISTRY)/broker:$(VERSION)

# --- Pre-PR Gate --------------------------------------------------------------

# Full quality gate: run this before opening a pull request.
# Sequence: lint → test with race detector → build binaries → build container images.
# All steps must pass; the chain stops on first failure.
.PHONY: pre-pr
pre-pr: lint test-race build image ## Full pre-PR gate: lint → test-race → build → image
	@echo ""
	@echo "✓ All pre-PR checks passed. Safe to open a pull request."

# --- Database Migrations ------------------------------------------------------

.PHONY: migrate-up
migrate-up: ## Apply all pending database migrations
	migrate -path $(MIGRATIONS_PATH) -database "$(DB_DSN)" up

.PHONY: migrate-down
migrate-down: ## Roll back the most recent database migration
	migrate -path $(MIGRATIONS_PATH) -database "$(DB_DSN)" down 1

.PHONY: migrate-status
migrate-status: ## Show current migration version and dirty state
	migrate -path $(MIGRATIONS_PATH) -database "$(DB_DSN)" version

# --- Kubernetes / Helm --------------------------------------------------------

.PHONY: helm-install
helm-install: ## Install the DMQ Helm chart into the dmq namespace (creates namespace if absent)
	helm install $(HELM_RELEASE) $(HELM_CHART) \
		--namespace $(HELM_NAMESPACE) \
		--create-namespace \
		--set global.image.tag=$(VERSION)

.PHONY: helm-upgrade
helm-upgrade: ## Upgrade the running DMQ release with the current chart and image version
	helm upgrade $(HELM_RELEASE) $(HELM_CHART) \
		--namespace $(HELM_NAMESPACE) \
		--set global.image.tag=$(VERSION)

.PHONY: helm-uninstall
helm-uninstall: ## Uninstall the DMQ Helm release (does not delete the namespace)
	helm uninstall $(HELM_RELEASE) --namespace $(HELM_NAMESPACE)

.PHONY: helm-render
helm-render: ## Dry-run render the Helm chart to stdout (no cluster required)
	helm template $(HELM_RELEASE) $(HELM_CHART) \
		--namespace $(HELM_NAMESPACE) \
		--set global.image.tag=$(VERSION)

# --- Utility ------------------------------------------------------------------

.PHONY: tidy
tidy: ## Run go mod tidy to sync dependencies
	go mod tidy

.PHONY: clean
clean: ## Remove compiled binaries and coverage reports
	rm -rf $(BIN_DIR) coverage.out
