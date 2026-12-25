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
	npx tsc -p bench
	npm run lint

.PHONY: format
format: node_modules ## Format all code
	golangci-lint fmt
	npm run format

.PHONY: test
test: test-go test-sdk test-tiket test-dashboard ## Run all tests (needs Docker)

.PHONY: test-go
test-go: ## Run the Go tests with the race detector
	go test -race -count=1 $(GO_PACKAGES)

.PHONY: test-sdk
test-sdk: build ## Run the SDK tests, including the tests that kill processes
	npm test --workspace sdk-ts

.PHONY: test-tiket
test-tiket: build ## Run the seven cases of the bus ticket example
	npm test --workspace examples/tiket

.PHONY: test-dashboard
test-dashboard: build ## Run the browser tests of the dashboard
	npx playwright install --only-shell chromium
	npm test --workspace dashboard

.PHONY: chaos
chaos: build ## Break everything while 300 tickets are sold, and check the promises
	go run ./chaos -seed $(or $(SEED),1) -orders $(or $(ORDERS),300) -duration $(or $(DURATION),20s)

.PHONY: bench
bench: build ## Measure workflows per second and latency (about two minutes)
	go run ./bench

# The demo only needs Docker. It does not touch the packages and binaries of this folder.

secret = $$(od -An -N$(1) -tx1 /dev/urandom | tr -d ' \n')

.env:
	@(umask 077; printf 'ESTAFET_API_KEY=%s\nDASHBOARD_PASSWORD=%s\n' "$(call secret,24)" "$(call secret,6)" > .env)
	@echo "Wrote .env with random secrets"

.PHONY: demo
demo: .env ## Build and start everything in Docker, and sell some tickets
	docker compose up --build --detach --wait
	@docker compose --progress quiet run --rm --no-deps -T demo
	@echo "Dashboard: http://$$(docker compose port dashboard 3000)"
	@echo "Password:  $$(sed -n 's/^DASHBOARD_PASSWORD=//p' .env)"
	@echo "Next:      make demo-crash, and later make demo-stop"

.PHONY: demo-crash
demo-crash: ## Kill all servers and workers while a ticket is being sold
	@scripts/demo-crash.sh

.PHONY: demo-stop
demo-stop: ## Stop the demo and delete its data
	docker compose --profile demo down --volumes
