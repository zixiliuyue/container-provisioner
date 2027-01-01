package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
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
	mode := flag.String("mode", "info", "运行模式：info | serve | exit | alloc | echo")
	addr := flag.String("addr", ":8080", "serve 模式监听地址")
	code := flag.Int("code", 0, "exit / echo 模式退出码")
	mb := flag.Int64("mb", 0, "alloc 模式申请并触碰的内存大小（MiB）")
	envKeys := flag.String("env", "", "echo 模式输出的环境变量键列表（逗号分隔）")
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

	if err := run(*mode, *addr, *code, *mb); err != nil {
		fmt.Fprintf(os.Stderr, "testworkload error: %v\n", err)
		os.Exit(1)
	}
}

func run(mode, addr string, code int, mb int64) error {
	switch mode {
	case "info":
		return runInfo()
	case "serve":
		return runServe(addr)
	case "exit":
		os.Exit(code)
		return nil
	case "alloc":
		return runAlloc(mb)
	default:
		return fmt.Errorf("unsupported mode %q (expected info, serve, exit, alloc, echo)", mode)
	}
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

func runServe(addr string) error {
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if err != nil && err != http.ErrServerClosed {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	// 打印真实监听地址，方便使用 :0 动态端口时由测试直接感知就绪状态。
	fmt.Printf("listening addr=%s hostname=%s pid=%d ip=%s\n", ln.Addr().String(), hostname, pid, ip)

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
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
