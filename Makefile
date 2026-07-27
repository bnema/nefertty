.PHONY: build test test-unit vet fmt fmt-check mocks proto proto-check check

MOCKERY_VERSION := v3.7.1
PROTOC ?= protoc
PROTOC_GEN_GO ?= protoc-gen-go
PROTOC_VERSION := libprotoc 35.1
PROTOC_GEN_GO_VERSION := protoc-gen-go v1.36.11
PROTO_SRC := internal/adapters/sessionproto/session.proto
PROTO_GO := internal/adapters/sessionproto/session.pb.go

build:
	CGO_ENABLED=0 go build ./...

test:
	CGO_ENABLED=1 go test ./... -race

test-unit:
	CGO_ENABLED=0 go test ./...

vet:
	CGO_ENABLED=0 go vet ./...

fmt:
	goimports -w $$(find . -name '*.go' -not -name '*.pb.go' -print)

fmt-check:
	@command -v goimports >/dev/null 2>&1 || { echo "goimports required; install with: go install golang.org/x/tools/cmd/goimports@latest" >&2; exit 1; }; \
		files="$$(find . -name '*.go' -not -name '*.pb.go' -print)"; \
		test -z "$$(goimports -l $$files)" || \
		(echo "goimports required for:"; goimports -l $$files; exit 1)

mocks:
	@version="$$(mockery version 2>/dev/null || true)"; \
	if [ "$$version" != "$(MOCKERY_VERSION)" ]; then \
		echo "mockery $(MOCKERY_VERSION) required; install with: go install github.com/vektra/mockery/v3@$(MOCKERY_VERSION)" >&2; \
		exit 1; \
	fi
	mockery

proto:
	@command -v $(PROTOC) >/dev/null 2>&1 || { echo "$(PROTOC) required; install $(PROTOC_VERSION)" >&2; exit 1; }
	@command -v $(PROTOC_GEN_GO) >/dev/null 2>&1 || { echo "$(PROTOC_GEN_GO) required; install with: go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11" >&2; exit 1; }
	test "$$($(PROTOC) --version)" = "$(PROTOC_VERSION)"
	test "$$($(PROTOC_GEN_GO) --version)" = "$(PROTOC_GEN_GO_VERSION)"
	$(PROTOC) --go_out=. --go_opt=paths=source_relative $(PROTO_SRC)

proto-check: proto
	git diff --exit-code -- $(PROTO_GO)

check: proto-check fmt-check build test-unit vet
