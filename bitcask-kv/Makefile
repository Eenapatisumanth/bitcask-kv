.PHONY: build test bench
build:
	go build -o kv ./cmd/kv
test:
	go test -race ./...
bench:
	go test -bench . -benchmem -run XXX ./store
