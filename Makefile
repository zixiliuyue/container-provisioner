.PHONY: test test-race build demo-cluster clean

BIN_DIR ?= /tmp/container-provisioner-bin

test:
	go test ./...

test-race:
	go test -v -race ./...

build:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/rail-master ./cmd/rail-master
	go build -o $(BIN_DIR)/rail-agent ./cmd/rail-agent
	go build -o $(BIN_DIR)/railctl ./cmd/railctl

# 仅打印本地单机多进程集群（1 Master + 2 Agent + railctl）的标准演示步骤，避免后台常驻进程遗留。
demo-cluster: build
	@echo "=== 二进制已构建至 $(BIN_DIR) ==="
	@echo "1) 启动控制面:"
	@echo "   $(BIN_DIR)/rail-master -listen 127.0.0.1:9090 -data-dir /tmp/rail-master-data -strategy BinPack"
	@echo "2) 新终端启动 Agent-1 (ProcDriver):"
	@echo "   $(BIN_DIR)/rail-agent -node-id node-1 -master 127.0.0.1:9090 -driver proc -cpu 2000 -mem 2048 -disk 4096 -port-start 20000 -port-end 20999 -labels zone=a,driver=proc"
	@echo "3) 新终端启动 Agent-2 (SimDriver):"
	@echo "   $(BIN_DIR)/rail-agent -node-id node-2 -master 127.0.0.1:9090 -driver sim -cpu 2000 -mem 2048 -disk 4096 -port-start 21000 -port-end 21999 -labels zone=b,driver=sim"
	@echo "4) 新终端执行 CLI 操作:"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 nodes"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 create -image busybox -cmd \"/bin/sh -c 'echo hello; sleep 30'\" -cpu 500 -mem 256 -disk 512 -port 8080 -restart Always -selector driver=proc -name demo-app"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 list"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 logs <container-id> -tail 20"

clean:
	rm -rf $(BIN_DIR)
