.PHONY: build test race vet fmt check demo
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
# The demo needs a web server, because browsers do not load WebAssembly from files.
demo:
	GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o web/tinydb.wasm ./cmd/wasm
	cp "$$(go env GOROOT)/lib/wasm/wasm_exec.js" web/
