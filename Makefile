.PHONY: build test test-unit vet fmt fmt-check mocks check

MOCKERY_VERSION := v3.7.1

build:
	CGO_ENABLED=0 go build ./...

test:
	CGO_ENABLED=1 go test ./... -race

test-unit:
	CGO_ENABLED=0 go test ./...

vet:
	CGO_ENABLED=0 go vet ./...

fmt:
	goimports -w .

fmt-check:
	@command -v goimports >/dev/null 2>&1 || { echo "goimports required; install with: go install golang.org/x/tools/cmd/goimports@latest" >&2; exit 1; }; \
		test -z "$$(goimports -l .)" || \
		(echo "goimports required for:"; goimports -l .; exit 1)

mocks:
	@version="$$(mockery version 2>/dev/null || true)"; \
	if [ "$$version" != "$(MOCKERY_VERSION)" ]; then \
		echo "mockery $(MOCKERY_VERSION) required; install with: go install github.com/vektra/mockery/v3@$(MOCKERY_VERSION)" >&2; \
		exit 1; \
	fi
	mockery

check: fmt-check build test-unit vet
