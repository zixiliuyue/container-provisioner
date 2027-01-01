.PHONY: test test-race vet build build-testworkload build-linux-e2e test-linux-priv demo-cluster clean

# 默认输出到项目根目录下已忽略的 ./bin，避免污染系统临时目录；可通过 BIN_DIR=... 覆盖。
BIN_DIR ?= ./bin

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

build:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/rail-master ./cmd/rail-master
	go build -o $(BIN_DIR)/rail-agent ./cmd/rail-agent
	go build -o $(BIN_DIR)/railctl ./cmd/railctl

# 静态编译容器靶程序（零 CGO 依赖），便于打包进无动态库的最小 rootfs。
build-testworkload:
	mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -o $(BIN_DIR)/testworkload ./cmd/testworkload

# 预先构建静态靶程序与全栈 Linux E2E 测试二进制，便于离线同步到具备特权的 Linux 主机执行验收。
build-linux-e2e: build-testworkload
	mkdir -p $(BIN_DIR)
	go test -c -o $(BIN_DIR)/linux_e2e.test ./test/linux_e2e

# 运行 Linux 原生运行时与全栈端到端验收；真实隔离用例需具备 CAP_SYS_ADMIN/CAP_NET_ADMIN 特权，非特权环境会自动 SKIP。
test-linux-priv:
	go test -v ./internal/runtime/linux/... ./test/linux_e2e/...

# 仅打印本地单机多进程集群（1 Master + 2 Agent + railctl）的标准演示步骤，避免后台常驻进程遗留。
demo-cluster: build
	@echo "=== Binaries built in $(BIN_DIR) ==="
	@echo "1) Start Control Plane:"
	@echo "   $(BIN_DIR)/rail-master -listen 127.0.0.1:9090 -data-dir /tmp/rail-master-data -strategy BinPack"
	@echo "2) Start Agent-1 (ProcDriver) in a new terminal:"
	@echo "   $(BIN_DIR)/rail-agent -node-id node-1 -master 127.0.0.1:9090 -driver proc -cpu 2000 -mem 2048 -disk 4096 -port-start 20000 -port-end 20999 -labels zone=a,driver=proc"
	@echo "3) Start Agent-2 (SimDriver) in a new terminal:"
	@echo "   $(BIN_DIR)/rail-agent -node-id node-2 -master 127.0.0.1:9090 -driver sim -cpu 2000 -mem 2048 -disk 4096 -port-start 21000 -port-end 21999 -labels zone=b,driver=sim"
	@echo "4) Run CLI operations in a new terminal:"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 nodes"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 create -image busybox -cmd \"/bin/sh -c 'echo hello; sleep 30'\" -cpu 500 -mem 256 -disk 512 -port 8080 -restart Always -selector driver=proc -name demo-app"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 list"
	@echo "   $(BIN_DIR)/railctl -master 127.0.0.1:9090 logs <container-id> -tail 20"

clean:
	rm -rf $(BIN_DIR)
