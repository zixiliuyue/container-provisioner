#!/usr/bin/env bash
# 特权 Linux 零跳过端到端验收脚本。
# 在具备 root 与 CAP_SYS_ADMIN/CAP_NET_ADMIN 能力的 Linux 主机上构建并运行
# linux_runtime.test 与 linux_e2e.test，默认启用 RAIL_REQUIRE_PRIVILEGED=1 严格门禁并校验零 SKIP。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${BIN_DIR:-$REPO_ROOT/bin}"
# 立即将相对 BIN_DIR 基于调用方 PWD 归一化为绝对路径，消除 make -C "$REPO_ROOT" 与脚本自身校验的路径基准差异。
case "$BIN_DIR" in
/*) ;;
*) BIN_DIR="$PWD/$BIN_DIR" ;;
esac
DRY_RUN=0
SKIP_BUILD=0
STRICT=1
TEST_FILTER=""

log() {
	printf '[priv-e2e %s] %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*"
}

usage() {
	cat <<'EOF'
Usage: scripts/run-privileged-e2e.sh [options]

Options:
  --strict           Enable strict zero-skip gate (RAIL_REQUIRE_PRIVILEGED=1, default)
  --allow-skip       Disable strict gate (RAIL_REQUIRE_PRIVILEGED=0)
  --dry-run          Print preflight diagnostics, build binaries, and verify fail-closed gate without running privileged isolation tests
  --skip-build       Skip make build-linux-e2e and require prebuilt binaries in BIN_DIR (avoids root-owned build outputs under sudo)
  -run, --run REGEX  Pass -test.run=REGEX filter to linux_runtime.test and linux_e2e.test
  -h, --help         Show this help message

Environment:
  BIN_DIR            Output directory for testworkload and *.test binaries (default: ./bin)
EOF
}

while [[ $# -gt 0 ]]; do
	case "$1" in
	--strict)
		STRICT=1
		shift
		;;
	--allow-skip)
		STRICT=0
		shift
		;;
	--dry-run)
		DRY_RUN=1
		shift
		;;
	--skip-build)
		SKIP_BUILD=1
		shift
		;;
	-run | --run)
		if [[ $# -lt 2 || -z "$2" ]]; then
			log "ERROR: $1 requires a non-empty regex argument"
			exit 2
		fi
		TEST_FILTER="$2"
		shift 2
		;;
	-run=* | --run=*)
		TEST_FILTER="${1#*=}"
		if [[ -z "$TEST_FILTER" ]]; then
			log "ERROR: empty regex passed to $1"
			exit 2
		fi
		shift
		;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		log "ERROR: unknown argument: $1"
		usage >&2
		exit 2
		;;
	esac
done

# 解析 /proc/self/status 中的指定 capability 字段（例如 CapEff 或 CapBnd）。
read_cap_hex() {
	local field="$1"
	awk -v key="${field}:" '$1 == key { print $2; exit }' /proc/self/status 2>/dev/null || true
}

cap_has_bit() {
	local hex="$1"
	local bit="$2"
	if [[ ! "$hex" =~ ^[0-9a-fA-F]+$ ]]; then
		return 1
	fi
	(( (16#$hex & (1 << bit)) != 0 ))
}

preflight_issues=()
preflight_has_caps=1

check_preflight() {
	local os_name uid cap_eff cap_bnd
	os_name="$(uname -s)"
	uid="$(id -u)"
	cap_eff="$(read_cap_hex CapEff)"
	cap_bnd="$(read_cap_hex CapBnd)"

	log "Preflight host: os=${os_name} uid=${uid} CapEff=${cap_eff:-missing} CapBnd=${cap_bnd:-missing}"

	if [[ "$os_name" != "Linux" ]]; then
		preflight_issues+=("requires Linux host (got ${os_name})")
	fi
	if [[ "$uid" != "0" ]]; then
		preflight_issues+=("requires root uid=0 (got uid=${uid}); run with sudo -E")
	fi
	# bit 21 = CAP_SYS_ADMIN（mount/pivot_root/namespace），bit 12 = CAP_NET_ADMIN（网桥/veth/路由）。
	if ! cap_has_bit "${cap_eff:-}" 21; then
		preflight_has_caps=0
		preflight_issues+=("CapEff=${cap_eff:-missing} lacks CAP_SYS_ADMIN (bit 21); check container CapBnd=${cap_bnd:-missing}")
	fi
	if ! cap_has_bit "${cap_eff:-}" 12; then
		preflight_has_caps=0
		preflight_issues+=("CapEff=${cap_eff:-missing} lacks CAP_NET_ADMIN (bit 12); check container CapBnd=${cap_bnd:-missing}")
	fi
	if [[ ! -d /sys/fs/cgroup ]]; then
		preflight_issues+=("missing /sys/fs/cgroup mount point")
	fi
	if ! command -v ip >/dev/null 2>&1; then
		preflight_issues+=("missing required command: ip (iproute2)")
	fi
	if ! command -v ps >/dev/null 2>&1; then
		preflight_issues+=("missing required command: ps (procps)")
	fi
	# overlay 内核模块可能按需动态加载，因此仅做非阻塞诊断提示；若宿主机确实不支持，运行时 StorageDriverOverlay 仍会 fail-closed。
	if [[ -r /proc/filesystems ]] && grep -qw overlay /proc/filesystems; then
		log "Preflight info: overlay filesystem present in /proc/filesystems"
	else
		log "Preflight warning: overlay not listed in /proc/filesystems (non-blocking; module may load on demand and StorageDriverOverlay fails closed if unsupported)"
	fi
}

check_preflight

if [[ ${#preflight_issues[@]} -gt 0 ]]; then
	for issue in "${preflight_issues[@]}"; do
		log "PREFLIGHT ISSUE: ${issue}"
	done
	if [[ "$DRY_RUN" -eq 0 ]]; then
		log "ERROR: preflight failed; refusing to run privileged E2E suite on an under-privileged host"
		exit 1
	fi
	log "DRY-RUN: continuing build and fail-closed gate verification despite missing host privileges"
else
	log "Preflight PASS: all Linux privileged prerequisites satisfied"
fi

if [[ "$SKIP_BUILD" -eq 1 ]]; then
	log "Skipping build (--skip-build); verifying prebuilt binaries in ${BIN_DIR}"
	for required_bin in "$BIN_DIR/testworkload" "$BIN_DIR/linux_runtime.test" "$BIN_DIR/linux_e2e.test"; do
		if [[ ! -f "$required_bin" || ! -x "$required_bin" ]]; then
			log "ERROR: missing or non-executable prebuilt binary: ${required_bin} (run make build-linux-e2e first)"
			exit 1
		fi
	done
else
	log "Building testworkload, linux_runtime.test, and linux_e2e.test into ${BIN_DIR}"
	make -C "$REPO_ROOT" BIN_DIR="$BIN_DIR" build-linux-e2e
fi

export RAIL_TESTWORKLOAD_BIN="$BIN_DIR/testworkload"
if [[ ! -f "$RAIL_TESTWORKLOAD_BIN" || ! -x "$RAIL_TESTWORKLOAD_BIN" ]]; then
	log "ERROR: expected executable testworkload at ${RAIL_TESTWORKLOAD_BIN}"
	exit 1
fi

TMP_LOG_DIR="$(mktemp -d)"
cleanup() {
	rm -rf "$TMP_LOG_DIR"
}
trap cleanup EXIT

if [[ "$DRY_RUN" -eq 1 ]]; then
	log "DRY-RUN: running unprivileged fail-closed gate test via linux_e2e.test"
	RAIL_REQUIRE_PRIVILEGED="$STRICT" "$BIN_DIR/linux_e2e.test" -test.v -test.count=1 \
		-test.run='^TestPrivilegedGateFailsClosedWhenUnprivileged$'

	if [[ "$preflight_has_caps" -eq 0 ]]; then
		log "DRY-RUN: verifying direct RAIL_REQUIRE_PRIVILEGED=1 failure (no SKIP) on unprivileged host"
		gate_log="$TMP_LOG_DIR/gate-check.log"
		set +e
		RAIL_REQUIRE_PRIVILEGED=1 "$BIN_DIR/linux_e2e.test" -test.v -test.count=1 \
			-test.run='^TestLinuxE2EFullStackProvisionAndFailover$' >"$gate_log" 2>&1
		gate_rc=$?
		set -e
		cat "$gate_log"
		if [[ "$gate_rc" -eq 0 ]]; then
			log "ERROR: expected non-zero exit when RAIL_REQUIRE_PRIVILEGED=1 without capabilities"
			exit 1
		fi
		if ! grep -q "RAIL_REQUIRE_PRIVILEGED" "$gate_log"; then
			log "ERROR: gate failure output missing RAIL_REQUIRE_PRIVILEGED marker"
			exit 1
		fi
		if grep -q -- "--- SKIP:" "$gate_log"; then
			log "ERROR: unexpected --- SKIP: under RAIL_REQUIRE_PRIVILEGED=1"
			exit 1
		fi
		log "DRY-RUN PASS: direct strict gate failed closed as expected (exit=${gate_rc}, 0 SKIP)"
	else
		log "DRY-RUN PASS: host has full privileges; skipped direct failure probe and did not run isolation tests"
	fi
	exit 0
fi

export RAIL_REQUIRE_PRIVILEGED="$STRICT"
RUN_ARGS=()
if [[ -n "$TEST_FILTER" ]]; then
	RUN_ARGS+=("-test.run=${TEST_FILTER}")
fi

total_run_count=0

run_suite() {
	local name="$1"
	local bin="$2"
	local log_file="$TMP_LOG_DIR/${name}.log"
	local skip_count run_count

	log "Running ${name} (RAIL_REQUIRE_PRIVILEGED=${RAIL_REQUIRE_PRIVILEGED}, filter=${TEST_FILTER:-<all>})"
	set +e
	"$bin" -test.v -test.count=1 ${RUN_ARGS[@]+"${RUN_ARGS[@]}"} 2>&1 | tee "$log_file"
	local rc=${PIPESTATUS[0]}
	set -e

	run_count="$(grep -cE '^=== RUN   ' "$log_file" || true)"
	skip_count="$(grep -c -- '--- SKIP:' "$log_file" || true)"
	total_run_count=$((total_run_count + run_count))
	log "Finished ${name}: exit=${rc} run_count=${run_count} skip_count=${skip_count}"

	if [[ "$rc" -ne 0 ]]; then
		log "ERROR: ${name} failed with exit=${rc}"
		exit "$rc"
	fi
	if [[ "$STRICT" -eq 1 && "$skip_count" -ne 0 ]]; then
		log "ERROR: ${name} reported ${skip_count} skipped test(s) under --strict (0 SKIP required)"
		exit 1
	fi
}

run_suite "linux_runtime" "$BIN_DIR/linux_runtime.test"
run_suite "linux_e2e" "$BIN_DIR/linux_e2e.test"
# 严格模式下至少必须命中并执行 1 个测试用例，防止 -run 正则拼写错误导致零匹配假绿灯。
if [[ "$STRICT" -eq 1 && "$total_run_count" -eq 0 ]]; then
	log "ERROR: matched 0 tests across linux_runtime and linux_e2e under --strict (filter=${TEST_FILTER:-<all>})"
	exit 1
fi
log "SUCCESS: privileged Linux E2E suites passed (strict=${STRICT}, run_count=${total_run_count}, 0 SKIP verified when strict=1)"
