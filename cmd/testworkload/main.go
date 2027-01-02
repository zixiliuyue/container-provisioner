package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	bytesPerMiB    = 1024 * 1024
	pageSizeBytes  = 4096
	shutdownWindow = 5 * time.Second
)

func main() {
	mode := flag.String("mode", "info", "运行模式：info | serve | exit | alloc | echo | probe")
	addr := flag.String("addr", ":8080", "serve 模式监听地址")
	drainDelay := flag.Duration("drain-delay", 0, "serve 模式收到 SIGTERM/SIGINT 后保持 200 OK 的摘流宽限期（必须 >= 0）")
	code := flag.Int("code", 0, "exit / echo 模式退出码")
	mb := flag.Int64("mb", 0, "alloc 模式申请并触碰的内存大小（MiB）")
	envKeys := flag.String("env", "", "echo 模式输出的环境变量键列表（逗号分隔）")
	probeROPath := flag.String("probe-ro-path", "/probe-ro-test", "probe 模式只读根文件系统写入探测路径")
	probeTmpPath := flag.String("probe-tmp-path", "/tmp/tmpfs-probe.txt", "probe 模式可写 tmpfs 探测路径")
	probeROVol := flag.String("probe-ro-vol", "", "probe 模式只读卷写入探测文件路径")
	probeRWVol := flag.String("probe-rw-vol", "", "probe 模式可写命名卷读写探测文件路径")
	probeWriteData := flag.String("probe-write-data", "", "probe 模式写入可写命名卷的探测内容")
	probeAbsent := flag.String("probe-check-absent", "", "probe 模式断言不存在的路径列表（逗号分隔）")
	probePresent := flag.String("probe-check-present", "", "probe 模式断言存在并读取内容的路径列表（逗号分隔）")
	probeSeccomp := flag.Bool("probe-seccomp", true, "probe 模式是否调用 unshare(CLONE_NEWNS) 验证默认 seccomp 拦截")
	flag.Parse()

	if *mode == "echo" {
		exitCode, err := runEcho(os.Stdin, os.Stdout, parseEnvKeys(*envKeys), *code)
		if err != nil {
			fmt.Fprintf(os.Stderr, "testworkload error: %v\n", err)
			os.Exit(1)
		}
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		return
	}

	if *mode == "probe" {
		report := runProbe(probeConfig{
			roPath:       *probeROPath,
			tmpPath:      *probeTmpPath,
			roVolPath:    *probeROVol,
			rwVolPath:    *probeRWVol,
			writeData:    *probeWriteData,
			checkAbsent:  parseEnvKeys(*probeAbsent),
			checkPresent: parseEnvKeys(*probePresent),
			checkSeccomp: *probeSeccomp,
		}, defaultProbeOps())
		enc, err := json.Marshal(report)
		if err != nil {
			fmt.Fprintf(os.Stderr, "testworkload error: marshal probe report: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(string(enc))
		return
	}

	if err := run(*mode, *addr, *code, *mb, *drainDelay); err != nil {
		fmt.Fprintf(os.Stderr, "testworkload error: %v\n", err)
		os.Exit(1)
	}
}

func run(mode, addr string, code int, mb int64, drainDelay time.Duration) error {
	switch mode {
	case "info":
		return runInfo()
	case "serve":
		return runServe(addr, drainDelay)
	case "exit":
		os.Exit(code)
		return nil
	case "alloc":
		return runAlloc(mb)
	default:
		return fmt.Errorf("unsupported mode %q (expected info, serve, exit, alloc, echo, probe)", mode)
	}
}

// FileCheck 记录单个文件存在性或读取结果，用于验证 OverlayFS whiteout 删除与卷内容持久化。
type FileCheck struct {
	Path   string `json:"path"`
	Exists bool   `json:"exists"`
	Data   string `json:"data,omitempty"`
	Error  string `json:"error,omitempty"`
}

// WriteCheck 记录只读/可写路径写入探测结果及底层 errno，供测试精确区分 EROFS 与其他权限错误。
type WriteCheck struct {
	Path    string `json:"path"`
	OK      bool   `json:"ok"`
	Errno   string `json:"errno,omitempty"`
	IsEROFS bool   `json:"is_erofs,omitempty"`
	Error   string `json:"error,omitempty"`
}

// ProbeReport 汇总容器内的身份降权、只读根、tmpfs、卷权限、whiteout 与 seccomp 探测结果，以单行 JSON 输出。
type ProbeReport struct {
	PID          int         `json:"pid"`
	UID          int         `json:"uid"`
	GID          int         `json:"gid"`
	EUID         int         `json:"euid"`
	EGID         int         `json:"egid"`
	ROWrite      *WriteCheck `json:"ro_write,omitempty"`
	TmpWriteOK   bool        `json:"tmp_write_ok"`
	TmpData      string      `json:"tmp_data,omitempty"`
	TmpError     string      `json:"tmp_error,omitempty"`
	ROVolWrite   *WriteCheck `json:"ro_vol_write,omitempty"`
	RWVolWrite   *WriteCheck `json:"rw_vol_write,omitempty"`
	RWVolRead    *FileCheck  `json:"rw_vol_read,omitempty"`
	Absent       []FileCheck `json:"absent,omitempty"`
	Present      []FileCheck `json:"present,omitempty"`
	UnshareErrno string      `json:"unshare_errno,omitempty"`
	UnshareEPERM bool        `json:"unshare_eperm"`
	UnshareError string      `json:"unshare_error,omitempty"`
	SeccompMode  int         `json:"seccomp_mode"`
	SeccompError string      `json:"seccomp_error,omitempty"`
}

type probeConfig struct {
	roPath       string
	tmpPath      string
	roVolPath    string
	rwVolPath    string
	writeData    string
	checkAbsent  []string
	checkPresent []string
	checkSeccomp bool
}

// probeOps 隔离系统调用与文件操作，便于无特权单测确定性验证探测逻辑而不触碰宿主机根路径或命名空间。
type probeOps struct {
	getpid    func() int
	getuid    func() int
	getgid    func() int
	geteuid   func() int
	getegid   func() int
	writeFile func(path string, data []byte, perm os.FileMode) error
	readFile  func(path string) ([]byte, error)
	stat      func(path string) (os.FileInfo, error)
	unshare   func(flags int) error
}

func defaultProbeOps() probeOps {
	return probeOps{
		getpid:    os.Getpid,
		getuid:    os.Getuid,
		getgid:    os.Getgid,
		geteuid:   os.Geteuid,
		getegid:   os.Getegid,
		writeFile: os.WriteFile,
		readFile:  os.ReadFile,
		stat:      os.Stat,
		unshare:   syscall.Unshare,
	}
}

func probeWrite(path string, data []byte, ops probeOps) *WriteCheck {
	err := ops.writeFile(path, data, 0o644)
	if err == nil {
		return &WriteCheck{Path: path, OK: true}
	}
	return &WriteCheck{
		Path:    path,
		OK:      false,
		Errno:   errnoName(err),
		IsEROFS: errors.Is(err, syscall.EROFS),
		Error:   err.Error(),
	}
}

func probeRead(path string, ops probeOps) *FileCheck {
	raw, err := ops.readFile(path)
	if err != nil {
		if os.IsNotExist(err) || errors.Is(err, syscall.ENOENT) {
			return &FileCheck{Path: path, Exists: false}
		}
		return &FileCheck{Path: path, Exists: false, Error: err.Error()}
	}
	return &FileCheck{Path: path, Exists: true, Data: string(raw)}
}

func errnoName(err error) string {
	var en syscall.Errno
	if !errors.As(err, &en) {
		return ""
	}
	switch en {
	case syscall.EPERM:
		return "EPERM"
	case syscall.EROFS:
		return "EROFS"
	case syscall.EACCES:
		return "EACCES"
	case syscall.ENOENT:
		return "ENOENT"
	case syscall.EINVAL:
		return "EINVAL"
	default:
		return en.Error()
	}
}

func parseSeccompMode(status string) (int, error) {
	for _, line := range strings.Split(status, "\n") {
		if !strings.HasPrefix(line, "Seccomp:") {
			continue
		}
		raw := strings.TrimSpace(strings.TrimPrefix(line, "Seccomp:"))
		mode, err := strconv.Atoi(raw)
		if err != nil {
			return -1, fmt.Errorf("parse Seccomp value %q: %w", raw, err)
		}
		return mode, nil
	}
	return -1, errors.New("Seccomp line not found in /proc/self/status")
}

// runProbe 依次执行身份、只读根、/tmp、RO/RW 卷、whiteout 存在性、/proc/self/status Seccomp 模式及 unshare(CLONE_NEWNS) 探测。
// 所有失败均如实记录进报告而非直接 os.Exit(1)，由调用方断言具体字段与 errno（如预期 EROFS/EPERM 与 SeccompMode=2）。
func runProbe(cfg probeConfig, ops probeOps) ProbeReport {
	report := ProbeReport{
		PID:         ops.getpid(),
		UID:         ops.getuid(),
		GID:         ops.getgid(),
		EUID:        ops.geteuid(),
		EGID:        ops.getegid(),
		SeccompMode: -1,
	}
	// 非 root + CapDrop ALL 本身就会让 unshare 返回 EPERM，必须独立读取 Seccomp 字段（2=SECCOMP_MODE_FILTER）才能确认 BPF 已加载。
	if statusRaw, err := ops.readFile("/proc/self/status"); err != nil {
		report.SeccompError = err.Error()
	} else if mode, err := parseSeccompMode(string(statusRaw)); err != nil {
		report.SeccompError = err.Error()
	} else {
		report.SeccompMode = mode
	}
	if cfg.roPath != "" {
		report.ROWrite = probeWrite(cfg.roPath, []byte("ro-check"), ops)
	}
	if cfg.tmpPath != "" {
		const marker = "tmpfs-probe-ok"
		if err := ops.writeFile(cfg.tmpPath, []byte(marker), 0o644); err != nil {
			report.TmpError = err.Error()
		} else if got, err := ops.readFile(cfg.tmpPath); err != nil {
			report.TmpError = err.Error()
		} else {
			report.TmpWriteOK = string(got) == marker
			report.TmpData = string(got)
		}
	}
	if cfg.roVolPath != "" {
		report.ROVolWrite = probeWrite(cfg.roVolPath, []byte("ro-vol-check"), ops)
	}
	if cfg.rwVolPath != "" {
		if cfg.writeData != "" {
			report.RWVolWrite = probeWrite(cfg.rwVolPath, []byte(cfg.writeData), ops)
		}
		report.RWVolRead = probeRead(cfg.rwVolPath, ops)
	}
	for _, p := range cfg.checkAbsent {
		_, err := ops.stat(p)
		if err == nil {
			report.Absent = append(report.Absent, FileCheck{Path: p, Exists: true})
		} else if os.IsNotExist(err) || errors.Is(err, syscall.ENOENT) {
			report.Absent = append(report.Absent, FileCheck{Path: p, Exists: false})
		} else {
			report.Absent = append(report.Absent, FileCheck{Path: p, Exists: false, Error: err.Error()})
		}
	}
	for _, p := range cfg.checkPresent {
		report.Present = append(report.Present, *probeRead(p, ops))
	}
	if cfg.checkSeccomp {
		// 默认 seccomp 白名单拦截 unshare(CLONE_NEWNS) 并返回 EPERM；即便未开 seccomp 也仅影响当前短命探针进程。
		if err := ops.unshare(syscall.CLONE_NEWNS); err != nil {
			report.UnshareErrno = errnoName(err)
			report.UnshareEPERM = errors.Is(err, syscall.EPERM)
			report.UnshareError = err.Error()
		}
	}
	return report
}

func parseEnvKeys(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		k := strings.TrimSpace(p)
		if k != "" {
			out = append(out, k)
		}
	}
	return out
}

// runEcho 逐行读取 r 并输出 ECHO:<line>（EOF 前无换行同样输出），
// 再按传入键列表输出 ENV:<KEY>=<VALUE>，最后返回指定退出码供 Exec 测试校验。
func runEcho(r io.Reader, w io.Writer, envKeys []string, code int) (int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		if _, err := fmt.Fprintf(w, "ECHO:%s\n", scanner.Text()); err != nil {
			return 1, fmt.Errorf("write echo line: %w", err)
		}
	}
	if err := scanner.Err(); err != nil {
		return 1, fmt.Errorf("read echo stdin: %w", err)
	}
	for _, rawKey := range envKeys {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			continue
		}
		if _, err := fmt.Fprintf(w, "ENV:%s=%s\n", key, os.Getenv(key)); err != nil {
			return 1, fmt.Errorf("write echo env: %w", err)
		}
	}
	return code, nil
}

// buildInfoLine 生成确定性排序的运行时自检摘要，便于端到端测试断言 PID/hostname/rootfs/env 隔离结果。
func buildInfoLine(pid int, hostname string, rootEntries, envVars []string) string {
	roots := append([]string(nil), rootEntries...)
	sort.Strings(roots)
	envs := append([]string(nil), envVars...)
	sort.Strings(envs)
	return fmt.Sprintf("PID=%d HOSTNAME=%s ROOT=%s ENV=%s",
		pid, hostname, strings.Join(roots, ","), strings.Join(envs, ","))
}

func runInfo() error {
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("get hostname: %w", err)
	}
	entries, err := os.ReadDir("/")
	if err != nil {
		return fmt.Errorf("read root dir: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	fmt.Println(buildInfoLine(os.Getpid(), hostname, names, os.Environ()))
	return nil
}

// selectPrimaryIP 从网卡地址列表中挑选首个非回环 IP（优先 IPv4），无可用地址时回退到 127.0.0.1。
func selectPrimaryIP(addrs []net.Addr) string {
	var ipv6Fallback string
	for _, addr := range addrs {
		var ip net.IP
		switch v := addr.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil || ip.IsLoopback() || ip.IsUnspecified() {
			continue
		}
		if v4 := ip.To4(); v4 != nil {
			return v4.String()
		}
		if ipv6Fallback == "" {
			ipv6Fallback = ip.String()
		}
	}
	if ipv6Fallback != "" {
		return ipv6Fallback
	}
	return "127.0.0.1"
}

func detectLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "127.0.0.1"
	}
	return selectPrimaryIP(addrs)
}

// newServeHandler 返回最小 HTTP 探测处理器，将当前容器 hostname、PID 与 IP 回传给调用方验证网络转发与隔离。
func newServeHandler(hostname string, pid int, ip string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "hostname=%s pid=%d ip=%s\n", hostname, pid, ip)
	})
}

func runServe(addr string, drainDelay time.Duration) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("get hostname: %w", err)
	}
	pid := os.Getpid()
	ip := detectLocalIP()
	return serveWithContext(ctx, addr, drainDelay, func(bound string) {
		// 打印真实监听地址，方便使用 :0 动态端口时由测试直接感知就绪状态。
		fmt.Printf("listening addr=%s hostname=%s pid=%d ip=%s\n", bound, hostname, pid, ip)
	})
}

// serveWithContext 启动探测 HTTP 服务并在 ctx 取消时按 drainDelay 延迟关闭监听：
// 滚动更新并发切主期间，节点 ServiceProxy 依赖心跳快照异步摘除旧后端；
// 若收到 SIGTERM 立即 close 监听会导致短暂 EOF，保持 drainDelay 窗口持续应答 200 OK 可消除该竞态。
func serveWithContext(ctx context.Context, addr string, drainDelay time.Duration, onListen func(string)) error {
	if drainDelay < 0 {
		return fmt.Errorf("drain-delay must not be negative, got %s", drainDelay)
	}
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("get hostname: %w", err)
	}
	pid := os.Getpid()
	ip := detectLocalIP()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Handler: newServeHandler(hostname, pid, ip),
	}

	errCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if err != nil && err != http.ErrServerClosed {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	if onListen != nil {
		onListen(ln.Addr().String())
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		if drainDelay > 0 {
			timer := time.NewTimer(drainDelay)
			// 摘流宽限期内继续监听 errCh，确保服务端意外崩溃时立即返回而不空等定时器。
			select {
			case err := <-errCh:
				timer.Stop()
				return err
			case <-timer.C:
			}
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("graceful shutdown: %w", err)
		}
		return <-errCh
	}
}

// allocateAndTouch 申请指定 MiB 内存并逐页写入非零字节：
// Linux 对未写入或全零页采用按需分配/零页共享，必须逐 4KB 页写入非零值才能触发真实 RSS 记账与 cgroup OOM。
func allocateAndTouch(mb int64) ([]byte, error) {
	if mb <= 0 {
		return nil, fmt.Errorf("mb must be positive, got %d", mb)
	}
	const maxInt = int64(^uint(0) >> 1)
	if mb > maxInt/bytesPerMiB {
		return nil, fmt.Errorf("mb overflows int: %d", mb)
	}
	totalBytes := int(mb * bytesPerMiB)
	buf := make([]byte, totalBytes)
	for i := 0; i < totalBytes; i += pageSizeBytes {
		buf[i] = 1
	}
	buf[totalBytes-1] = 1
	return buf, nil
}

func runAlloc(mb int64) error {
	buf, err := allocateAndTouch(mb)
	if err != nil {
		return err
	}
	fmt.Printf("ALLOCATED_MB=%d PID=%d\n", mb, os.Getpid())

	// 保持已触碰内存存活直到收到终止信号，便于父进程观测 cgroup 内存水位或触发 OOM kill。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	<-ctx.Done()
	runtime.KeepAlive(buf)
	return nil
}
