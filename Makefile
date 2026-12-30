GO ?= go
COVER_MIN ?= 95

export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test race cover examples service check

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check Go formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Check go.mod and go.sum
	$(TIDY)

vet: ## Run go vet
	$(GO) vet ./...

test: ## Run tests
	$(GO) test -count=1 ./...

race: ## Run shuffled tests with the race detector
	$(GO) test -race -count=1 -shuffle=on ./...

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

cover: ## Run shuffled race tests and enforce the library coverage threshold
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile="$$tmp/coverage.out" ./...; \
	$(GO) tool cover -func="$$tmp/coverage.out" > "$$tmp/report"; \
	awk -v min="$(COVER_MIN)" '/^total:/ { print "coverage: " $$NF " (minimum " min "%)"; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"

examples: ## Start the HTTP example
	$(GO) run ./examples/http

service: ## Check the multi-protocol order service, including its integration tests
	cd examples/service && $(TIDY) && $(GO) vet -tags=integration ./... && \
		$(GO) test -race -count=1 -shuffle=on -tags=integration ./...

check: fmt-check tidy vet fix cover service ## Run the same checks as CI
