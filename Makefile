.PHONY: test test-race build

BIN_DIR ?= /tmp/container-provisioner-bin

test:
	go test ./...

test-race:
	go test -v -race ./...

build:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/ ./...
