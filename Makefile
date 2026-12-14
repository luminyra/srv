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
	@files="$$(gofmt -l .)"; if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi

ifeq ($(GOWORK),off)
TIDY = $(GO) mod tidy -diff
else
TIDY = python3 "$(CURDIR)/scripts/check-tidy.py" "$(GO)"
endif

tidy: ## Check go.mod and go.sum
	$(TIDY)

vet: ## Run go vet
	$(GO) vet ./...

test: ## Run tests
	$(GO) test -count=1 ./...

race: ## Run shuffled tests with the race detector
	$(GO) test -race -count=1 -shuffle=on ./...

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@status=0; for mod in $$(find . -name go.mod -not -path './.git/*' | sort); do \
		dir=$$(dirname "$$mod"); out=$$(cd "$$dir" && $(GO) fix -diff ./...); \
		if [ -n "$$out" ]; then printf '%s\n' "$$out"; status=1; fi; \
	done; exit $$status

cover: ## Run shuffled race tests and enforce the library coverage threshold
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile="$$tmp/coverage.out" ./...; \
	total=$$($(GO) tool cover -func="$$tmp/coverage.out" | awk '/^total:/ { sub(/%/, "", $$NF); print $$NF }'); \
	echo "coverage: $$total% (minimum $(COVER_MIN)%)"; \
	awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit !(total >= min) }'

examples: ## Start the HTTP example
	$(GO) run ./examples/http

service: ## Check the multi-protocol order service, including its integration tests
	cd examples/service && $(TIDY) && $(GO) vet -tags=integration ./... && \
		$(GO) test -race -count=1 -shuffle=on -tags=integration ./...

check: fmt-check tidy vet fix cover service ## Run the same checks as CI
