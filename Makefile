SHELL := /bin/bash
.DEFAULT_GOAL := help

GO_PACKAGES := ./...

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  make %-14s %s\n", $$1, $$2}'

node_modules: package.json package-lock.json
	npm ci --no-audit --no-fund
	@touch node_modules

.PHONY: build
build: node_modules ## Build the server and all TypeScript packages
	go build -o bin/estafet ./server/cmd/estafet
	npm run build

.PHONY: generate
generate: node_modules ## Generate code from the proto files
	npx buf lint
	npx buf generate

.PHONY: lint
lint: node_modules ## Check style and types
	golangci-lint run
	npm run build --workspace sdk-ts
	npm run typecheck --workspaces --if-present
	npm run lint

.PHONY: format
format: node_modules ## Format all code
	golangci-lint fmt
	npm run format

.PHONY: test
test: test-go test-sdk test-tiket ## Run all tests (needs Docker)

.PHONY: test-go
test-go: ## Run the Go tests with the race detector
	go test -race -count=1 $(GO_PACKAGES)

.PHONY: test-sdk
test-sdk: build ## Run the SDK tests, including the tests that kill processes
	npm test --workspace sdk-ts

.PHONY: test-tiket
test-tiket: build ## Run the seven cases of the bus ticket example
	npm test --workspace examples/tiket
