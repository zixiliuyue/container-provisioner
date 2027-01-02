.PHONY: test test-race vet build build-testworkload build-linux-e2e test-linux-priv test-linux-priv-strict demo-cluster demo-cluster-ha clean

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

# 预先构建静态靶程序、运行时测试与全栈 Linux E2E 测试二进制，便于离线同步到具备特权的 Linux 主机执行验收。
build-linux-e2e: build-testworkload
	mkdir -p $(BIN_DIR)
	go test -c -o $(BIN_DIR)/linux_runtime.test ./internal/runtime/linux
	go test -c -o $(BIN_DIR)/linux_e2e.test ./test/linux_e2e

# 运行 Linux 原生运行时与全栈端到端验收；真实隔离用例需具备 CAP_SYS_ADMIN/CAP_NET_ADMIN 特权，非特权环境会自动 SKIP。
test-linux-priv:
	go test -v ./internal/runtime/linux/... ./test/linux_e2e/...

# 特权 Linux 严格零跳过验收：依赖具备 root 与 CAP_SYS_ADMIN/CAP_NET_ADMIN 的宿主机，
# 缺失能力或出现任意 --- SKIP: 时由 RAIL_REQUIRE_PRIVILEGED=1 与脚本强校验共同拦截失败。
test-linux-priv-strict: build-linux-e2e
	RAIL_REQUIRE_PRIVILEGED=1 RAIL_TESTWORKLOAD_BIN=$(abspath $(BIN_DIR)/testworkload) BIN_DIR=$(abspath $(BIN_DIR)) ./scripts/run-privileged-e2e.sh --strict --skip-build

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

# 仅打印 3 节点 Raft HA + 全链路 mTLS 集群演示命令，避免遗留后台进程与临时证书。
demo-cluster-ha: build
	@echo "=== Binaries built in $(BIN_DIR) ==="
	@echo "1) Prepare CA and role certificates (OU=master / OU=agent / OU=cli; SANs include 127.0.0.1,localhost):"
	@echo "   CERT_DIR=/tmp/rail-pki   # ca.crt, master-{1,2,3}.{crt,key}, agent-{1,2}.{crt,key}, cli.{crt,key}"
	@echo "2) Start 3 Raft rail-master nodes with gRPC/Raft mTLS and HTTPS Web UI mTLS:"
	@echo "   PEERS=master-1=127.0.0.1:9091,master-2=127.0.0.1:9092,master-3=127.0.0.1:9093"
	@echo "   $(BIN_DIR)/rail-master -node-id master-1 -peers \$$PEERS -listen 127.0.0.1:9091 -http-listen 127.0.0.1:8081 -data-dir /tmp/rail-m1 -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/master-1.crt -tls-key \$$CERT_DIR/master-1.key -http-tls-cert \$$CERT_DIR/master-1.crt -http-tls-key \$$CERT_DIR/master-1.key -http-tls-client-ca \$$CERT_DIR/ca.crt"
	@echo "   $(BIN_DIR)/rail-master -node-id master-2 -peers \$$PEERS -listen 127.0.0.1:9092 -http-listen 127.0.0.1:8082 -data-dir /tmp/rail-m2 -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/master-2.crt -tls-key \$$CERT_DIR/master-2.key -http-tls-cert \$$CERT_DIR/master-2.crt -http-tls-key \$$CERT_DIR/master-2.key -http-tls-client-ca \$$CERT_DIR/ca.crt"
	@echo "   $(BIN_DIR)/rail-master -node-id master-3 -peers \$$PEERS -listen 127.0.0.1:9093 -http-listen 127.0.0.1:8083 -data-dir /tmp/rail-m3 -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/master-3.crt -tls-key \$$CERT_DIR/master-3.key -http-tls-cert \$$CERT_DIR/master-3.crt -http-tls-key \$$CERT_DIR/master-3.key -http-tls-client-ca \$$CERT_DIR/ca.crt"
	@echo "3) Start multi-master mTLS Agents:"
	@echo "   MASTERS=127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093"
	@echo "   $(BIN_DIR)/rail-agent -node-id agent-1 -master \$$MASTERS -driver proc -port-start 20000 -port-end 20999 -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/agent-1.crt -tls-key \$$CERT_DIR/agent-1.key"
	@echo "   $(BIN_DIR)/rail-agent -node-id agent-2 -master \$$MASTERS -driver sim  -port-start 21000 -port-end 21999 -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/agent-2.crt -tls-key \$$CERT_DIR/agent-2.key"
	@echo "4) Query cluster status & manage workloads via multi-master railctl:"
	@echo "   $(BIN_DIR)/railctl -master \$$MASTERS -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/cli.crt -tls-key \$$CERT_DIR/cli.key cluster -output table"
	@echo "   $(BIN_DIR)/railctl -master \$$MASTERS -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/cli.crt -tls-key \$$CERT_DIR/cli.key create -image busybox -cmd \"/bin/sh -c 'echo ha-ok; sleep 60'\" -name ha-app"
	@echo "   $(BIN_DIR)/railctl -master \$$MASTERS -tls-ca \$$CERT_DIR/ca.crt -tls-cert \$$CERT_DIR/cli.crt -tls-key \$$CERT_DIR/cli.key events -follow"

clean:
	rm -rf $(BIN_DIR)
