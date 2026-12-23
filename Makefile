.PHONY: build test race vet fmt check
build:
	go build -o bin/ ./cmd/tinydb
test:
	go test ./...
race:
	go test -race ./...
vet:
	go vet ./...
fmt:
	gofmt -w .
check: vet test
