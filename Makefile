.PHONY: build test vet fmt fmt-check check

build:
	CGO_ENABLED=0 go build ./...

test:
	CGO_ENABLED=0 go test ./...

vet:
	CGO_ENABLED=0 go vet ./...

fmt:
	goimports -w .

fmt-check:
	@test -z "$$(goimports -l .)" || \
		(echo "goimports required for:"; goimports -l .; exit 1)

check: fmt-check build test vet
