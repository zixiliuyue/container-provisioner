package webui_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"github.com/zixiliuyue/container-provisioner/internal/webui"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockInspector struct {
	mu          sync.Mutex
	nodes       []domain.NodeRecord
	containers  []domain.ContainerRecord
	stats       map[string]domain.ContainerStats
	events      []domain.EventRecord
	subscribers map[int]chan domain.EventRecord
	nextSubID   int
	onSnapshot  func()
	lastLogReq  *apiv1.StreamLogsReq
	logErr      error
	logEntries  []apiv1.LogEntry
	logFollow   func(ctx context.Context, req *apiv1.StreamLogsReq, send func(*apiv1.LogEntry) error) error
}

func newMockInspector() *mockInspector {
	return &mockInspector{
		stats:       make(map[string]domain.ContainerStats),
		subscribers: make(map[int]chan domain.EventRecord),
	}
}

func (m *mockInspector) ListNodes() []domain.NodeRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]domain.NodeRecord, len(m.nodes))
	copy(out, m.nodes)
	return out
}

func (m *mockInspector) ListContainers() []domain.ContainerRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]domain.ContainerRecord, len(m.containers))
	copy(out, m.containers)
	return out
}

func (m *mockInspector) SnapshotStats() map[string]domain.ContainerStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]domain.ContainerStats, len(m.stats))
	for k, v := range m.stats {
		out[k] = v
	}
	return out
}

func (m *mockInspector) SnapshotEvents(filter store.EventFilter) []domain.EventRecord {
	m.mu.Lock()
	hook := m.onSnapshot
	m.onSnapshot = nil
	m.mu.Unlock()
	// 允许测试在 Subscribe 之后、读取快照之前插入并发事件，模拟真实回放与实时窗口重叠。
	if hook != nil {
		hook()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	limit := filter.Limit
	if limit <= 0 {
		limit = 200
	} else if limit > 1000 {
		limit = 1000
	}

	match := func(ev domain.EventRecord) bool {
		// 与 store.Engine 保持精确匹配：按租户查询时排除空 Namespace 的集群级事件。
		if filter.Namespace != "" && ev.Namespace != filter.Namespace {
			return false
		}
		if filter.ResourceKind != "" && ev.ResourceKind != filter.ResourceKind {
			return false
		}
		if filter.ResourceID != "" && ev.ResourceID != filter.ResourceID {
			return false
		}
		if filter.NodeID != "" && ev.NodeID != filter.NodeID {
			return false
		}
		if filter.Reason != "" && ev.Reason != filter.Reason {
			return false
		}
		return true
	}

	if filter.SinceSeq > 0 {
		out := make([]domain.EventRecord, 0)
		for _, ev := range m.events {
			if ev.Seq <= filter.SinceSeq || !match(ev) {
				continue
			}
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
		return out
	}

	out := make([]domain.EventRecord, 0)
	for i := len(m.events) - 1; i >= 0; i-- {
		ev := m.events[i]
		if !match(ev) {
			continue
		}
		out = append(out, ev)
		if len(out) >= limit {
			break
		}
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func (m *mockInspector) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	if bufSize <= 0 {
		bufSize = 64
	}
	ch := make(chan domain.EventRecord, bufSize)
	m.mu.Lock()
	id := m.nextSubID
	m.nextSubID++
	m.subscribers[id] = ch
	m.mu.Unlock()
	return ch, func() {
		m.mu.Lock()
		if existing, ok := m.subscribers[id]; ok {
			delete(m.subscribers, id)
			close(existing)
		}
		m.mu.Unlock()
	}
}

func (m *mockInspector) subscriberCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.subscribers)
}

func (m *mockInspector) publishEvent(ev domain.EventRecord) {
	m.mu.Lock()
	m.events = append(m.events, ev)
	subs := make([]chan domain.EventRecord, 0, len(m.subscribers))
	for _, ch := range m.subscribers {
		subs = append(subs, ch)
	}
	m.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *mockInspector) StreamContainerLogs(ctx context.Context, req *apiv1.StreamLogsReq, send func(*apiv1.LogEntry) error) error {
	m.mu.Lock()
	cp := *req
	m.lastLogReq = &cp
	logErr := m.logErr
	followFn := m.logFollow
	entries := append([]apiv1.LogEntry(nil), m.logEntries...)
	m.mu.Unlock()

	if req.ContainerID == "missing" {
		return status.Errorf(codes.NotFound, "container %s not found", req.ContainerID)
	}
	if logErr != nil {
		return logErr
	}
	if req.Follow && followFn != nil {
		return followFn(ctx, req, send)
	}
	for i := range entries {
		e := entries[i]
		if err := send(&e); err != nil {
			return err
		}
	}
	return nil
}

func TestWebUIOverviewSSEAndPrometheusMetrics(t *testing.T) {
	now := time.Date(2027, 1, 1, 14, 0, 0, 0, time.UTC)
	weirdNodeID := "node-\"quote\nline\\end"
	weirdCtrName := "web-\"quote\nline\\end"

	mock := newMockInspector()
	mock.nodes = []domain.NodeRecord{
		{
			ID:             "node-a",
			Address:        "10.0.0.1:9091",
			Connectivity:   domain.NodeReady,
			Draining:       false,
			Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 4096, DiskMB: 51200},
			Allocated:      domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 2048},
			PortRangeStart: 9000,
			PortRangeEnd:   9099,
			LastHeartbeat:  now,
		},
		{
			ID:             weirdNodeID,
			Address:        "10.0.0.2:9091",
			Connectivity:   domain.NodeReady,
			Draining:       true,
			Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 102400},
			Allocated:      domain.ResourceSpec{CPUMillis: 1500, MemoryMB: 2048, DiskMB: 10240},
			AllocatedPorts: map[int32]string{8080: "ctr-1"},
			PortRangeStart: 8000,
			PortRangeEnd:   8099,
			LastHeartbeat:  now,
		},
	}
	mock.containers = []domain.ContainerRecord{
		{
			ID:           "ctr-2",
			Name:         "worker-b",
			NodeID:       "node-a",
			Spec:         domain.ContainerSpec{Image: "busybox:latest"},
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualFailed,
			Ready:        false,
			RestartCount: 3,
			ProbeMessage: "liveness failed",
			CreatedAt:    now,
			UpdatedAt:    now,
		},
		{
			ID:           "ctr-1",
			Name:         weirdCtrName,
			NodeID:       weirdNodeID,
			Spec:         domain.ContainerSpec{Image: "nginx:alpine"},
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualRunning,
			Ready:        true,
			RestartCount: 1,
			CreatedAt:    now,
			UpdatedAt:    now,
		},
	}
	mock.stats["ctr-1"] = domain.ContainerStats{
		ContainerID:      "ctr-1",
		NodeID:           weirdNodeID,
		CPUPercent:       42.5,
		MemoryBytes:      134217728,
		MemoryLimitBytes: 536870912,
		PidsCurrent:      12,
		PidsLimit:        256,
		CollectedAt:      now,
	}
	mock.events = []domain.EventRecord{
		{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "ctr-1", Message: "created"},
		{ID: "ev-2", Seq: 2, Timestamp: now.Add(time.Second), Type: domain.EventWarning, Reason: "LivenessFailed", ResourceKind: "Container", ResourceID: "ctr-2", NodeID: "node-a", Message: "http 500"},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 1. 校验首页 HTML：无外部 CDN，无 innerHTML，使用 textContent 构建 DOM。
	t.Run("root dashboard html", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/")
		if err != nil {
			t.Fatalf("GET /: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Fatalf("Content-Type = %q, want text/html prefix", ct)
		}
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /: %v", err)
		}
		html := string(raw)
		for _, want := range []string{"Rail Provisioner", `rel="icon" href="data:,"`, ".truncate-cell", "textContent", "createElement", "/api/v1/overview", "/api/v1/events", "/metrics", "overviewSeq", "sseCursorSeq", "mergeEvents", "await fetchFilteredEvents()"} {
			if !strings.Contains(html, want) {
				t.Fatalf("dashboard HTML missing marker %q", want)
			}
		}
		for _, forbidden := range []string{"innerHTML", "outerHTML", "document.write", "https://", "http://", "state.latestSeq"} {
			if strings.Contains(html, forbidden) {
				t.Fatalf("dashboard HTML contains forbidden marker %q", forbidden)
			}
		}
		overviewIdx := strings.Index(html, "async function fetchOverview(")
		stopLogIdx := strings.Index(html, "function stopLogStream(")
		if overviewIdx < 0 || stopLogIdx <= overviewIdx {
			t.Fatalf("dashboard HTML missing fetchOverview section boundaries")
		}
		overviewBody := html[overviewIdx:stopLogIdx]
		for _, want := range []string{"mergeEvents(data.events)", "await fetchFilteredEvents()", "state.overviewSeq = latestSeq"} {
			if !strings.Contains(overviewBody, want) {
				t.Fatalf("fetchOverview missing expected marker %q", want)
			}
		}
	})

	// 2. 校验 /api/v1/overview JSON 聚合结果。
	t.Run("overview json", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview")
		if err != nil {
			t.Fatalf("GET /api/v1/overview: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		var payload struct {
			Summary struct {
				NodesTotal         int   `json:"nodes_total"`
				NodesReady         int   `json:"nodes_ready"`
				NodesDraining      int   `json:"nodes_draining"`
				ContainersTotal    int   `json:"containers_total"`
				ContainersRunning  int   `json:"containers_running"`
				ContainersReady    int   `json:"containers_ready"`
				ContainersFailed   int   `json:"containers_failed"`
				CPUAllocatedMillis int64 `json:"cpu_allocated_millis"`
				TotalRestarts      int   `json:"total_restarts"`
			} `json:"summary"`
			Nodes      []domain.NodeRecord              `json:"nodes"`
			Containers []domain.ContainerRecord         `json:"containers"`
			Stats      map[string]domain.ContainerStats `json:"stats"`
			Events     []domain.EventRecord             `json:"events"`
			LatestSeq  uint64                           `json:"latest_seq"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			t.Fatalf("decode overview: %v", err)
		}
		if payload.Summary.NodesTotal != 2 || payload.Summary.NodesReady != 2 || payload.Summary.NodesDraining != 1 {
			t.Fatalf("unexpected node summary: %+v", payload.Summary)
		}
		if payload.Summary.ContainersTotal != 2 || payload.Summary.ContainersRunning != 1 || payload.Summary.ContainersReady != 1 || payload.Summary.ContainersFailed != 1 {
			t.Fatalf("unexpected container summary: %+v", payload.Summary)
		}
		if payload.Summary.CPUAllocatedMillis != 2000 || payload.Summary.TotalRestarts != 4 {
			t.Fatalf("unexpected resource summary: %+v", payload.Summary)
		}
		if payload.LatestSeq != 2 || len(payload.Events) != 2 || len(payload.Nodes) != 2 || len(payload.Containers) != 2 {
			t.Fatalf("unexpected overview collections: latest_seq=%d events=%d nodes=%d containers=%d",
				payload.LatestSeq, len(payload.Events), len(payload.Nodes), len(payload.Containers))
		}
		if payload.Stats["ctr-1"].CPUPercent != 42.5 {
			t.Fatalf("unexpected stats for ctr-1: %+v", payload.Stats["ctr-1"])
		}
	})

	// 3. 校验 Prometheus /metrics 导出格式、必需指标、排序稳定性与标签值严格转义。
	t.Run("prometheus metrics escaping and determinism", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		wantCT := "text/plain; version=0.0.4; charset=utf-8"
		if ct := resp.Header.Get("Content-Type"); ct != wantCT {
			t.Fatalf("Content-Type = %q, want %q", ct, wantCT)
		}
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /metrics: %v", err)
		}
		body := string(raw)

		wantEscapedNode := `node-\"quote\nline\\end`
		wantEscapedCtr := `web-\"quote\nline\\end`
		for _, want := range []string{
			"rail_nodes_total",
			"rail_node_cpu_capacity_millis",
			"rail_node_cpu_allocated_millis",
			"rail_node_memory_capacity_mb",
			"rail_node_memory_allocated_mb",
			"rail_node_disk_capacity_mb",
			"rail_node_disk_allocated_mb",
			"rail_containers_total",
			"rail_container_cpu_percent",
			"rail_container_memory_bytes",
			"rail_container_restarts_total",
			"rail_events_total",
			fmt.Sprintf(`rail_node_cpu_allocated_millis{node_id="%s"} 1500`, wantEscapedNode),
			fmt.Sprintf(`rail_container_cpu_percent{container_id="ctr-1",name="%s",node_id="%s"} 42.5`, wantEscapedCtr, wantEscapedNode),
			fmt.Sprintf(`rail_container_memory_bytes{container_id="ctr-1",name="%s",node_id="%s"} 134217728`, wantEscapedCtr, wantEscapedNode),
			fmt.Sprintf(`rail_container_restarts_total{container_id="ctr-1",name="%s",node_id="%s"} 1`, wantEscapedCtr, wantEscapedNode),
			`rail_container_restarts_total{container_id="ctr-2",name="worker-b",node_id="node-a"} 3`,
			`rail_events_total{reason="Created",type="Normal"} 1`,
			`rail_events_total{reason="LivenessFailed",type="Warning"} 1`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("metrics output missing %q\nfull output:\n%s", want, body)
			}
		}

		// ASCII 中 '"' (34) < 'a' (97)，输入顺序为 node-a 在前，导出应重排为 node-"quote... 在前。
		idxA := strings.Index(body, `rail_node_cpu_allocated_millis{node_id="node-a"} 500`)
		idxWeird := strings.Index(body, fmt.Sprintf(`rail_node_cpu_allocated_millis{node_id="%s"} 1500`, wantEscapedNode))
		if idxA < 0 || idxWeird < 0 || idxWeird > idxA {
			t.Fatalf("expected sorted node metrics with weird before node-a (idxWeird=%d, idxA=%d)", idxWeird, idxA)
		}
	})

	// 4. 校验 SSE 事件流：since_seq=1 回放 seq 2、继续接收实时 seq 3，并在 ctx 取消时干净退出。
	t.Run("events sse follow and cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1&since_seq=1", nil)
		if err != nil {
			t.Fatalf("new sse request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET events sse: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			t.Fatalf("Content-Type = %q, want text/event-stream", ct)
		}

		reader := bufio.NewReader(resp.Body)
		ev2 := readNextSSEEvent(t, reader)
		if ev2.Seq != 2 || ev2.Reason != "LivenessFailed" {
			t.Fatalf("first SSE event = %+v, want seq=2 LivenessFailed", ev2)
		}

		// 发布实时事件并验证 SSE 无轮询实时推送。
		mock.publishEvent(domain.EventRecord{
			ID:           "ev-3",
			Seq:          3,
			Timestamp:    now.Add(2 * time.Second),
			Type:         domain.EventNormal,
			Reason:       "ReadinessPassed",
			ResourceKind: "Container",
			ResourceID:   "ctr-1",
			Message:      "ready",
		})
		ev3 := readNextSSEEvent(t, reader)
		if ev3.Seq != 3 || ev3.Reason != "ReadinessPassed" {
			t.Fatalf("second SSE event = %+v, want seq=3 ReadinessPassed", ev3)
		}

		cancel()
		if _, err := reader.ReadString('\n'); err == nil {
			t.Fatalf("expected SSE stream error after context cancel")
		}
	})

	// 5. 校验日志接口：missing -> 404，默认 tail=100，JSON 与 SSE 跟踪，以及错误码映射。
	t.Run("container logs errors and streaming", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/containers/missing/logs")
		if err != nil {
			t.Fatalf("GET missing logs: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("missing logs status = %d, want 404", resp.StatusCode)
		}

		respFollowMissing, err := http.Get(ts.URL + "/api/v1/containers/missing/logs?follow=1")
		if err != nil {
			t.Fatalf("GET missing follow logs: %v", err)
		}
		respFollowMissing.Body.Close()
		if respFollowMissing.StatusCode != http.StatusNotFound {
			t.Fatalf("missing follow logs status = %d, want 404", respFollowMissing.StatusCode)
		}

		mock.mu.Lock()
		mock.logEntries = []apiv1.LogEntry{
			{Timestamp: now, Stream: "stdout", Line: "hello world"},
		}
		mock.mu.Unlock()

		respOK, err := http.Get(ts.URL + "/api/v1/containers/ctr-1/logs")
		if err != nil {
			t.Fatalf("GET ctr-1 logs: %v", err)
		}
		defer respOK.Body.Close()
		if respOK.StatusCode != http.StatusOK {
			t.Fatalf("logs status = %d, want 200", respOK.StatusCode)
		}
		var logPayload struct {
			ContainerID string           `json:"container_id"`
			Lines       []apiv1.LogEntry `json:"lines"`
		}
		if err := json.NewDecoder(respOK.Body).Decode(&logPayload); err != nil {
			t.Fatalf("decode logs: %v", err)
		}
		if logPayload.ContainerID != "ctr-1" || len(logPayload.Lines) != 1 || logPayload.Lines[0].Line != "hello world" {
			t.Fatalf("unexpected log payload: %+v", logPayload)
		}
		mock.mu.Lock()
		gotTail := mock.lastLogReq.Tail
		mock.mu.Unlock()
		if gotTail != 100 {
			t.Fatalf("default tail = %d, want 100", gotTail)
		}

		// 验证 gRPC 错误码到 HTTP 状态码的精确映射。
		cases := []struct {
			name string
			code codes.Code
			want int
		}{
			{"invalid", codes.InvalidArgument, http.StatusBadRequest},
			{"precondition", codes.FailedPrecondition, http.StatusConflict},
			{"unavailable", codes.Unavailable, http.StatusServiceUnavailable},
		}
		for _, tc := range cases {
			mock.mu.Lock()
			mock.logErr = status.Error(tc.code, tc.name)
			mock.mu.Unlock()
			r, err := http.Get(ts.URL + "/api/v1/containers/ctr-1/logs")
			if err != nil {
				t.Fatalf("GET logs (%s): %v", tc.name, err)
			}
			r.Body.Close()
			if r.StatusCode != tc.want {
				t.Fatalf("grpc %s -> HTTP %d, want %d", tc.code, r.StatusCode, tc.want)
			}
		}
		mock.mu.Lock()
		mock.logErr = nil
		mock.mu.Unlock()

		// 验证 follow=1 日志 SSE 输出。
		mock.mu.Lock()
		mock.logFollow = func(_ context.Context, _ *apiv1.StreamLogsReq, send func(*apiv1.LogEntry) error) error {
			return send(&apiv1.LogEntry{Timestamp: now, Stream: "stderr", Line: "live line"})
		}
		mock.mu.Unlock()
		rSSE, err := http.Get(ts.URL + "/api/v1/containers/ctr-1/logs?follow=1&tail=10")
		if err != nil {
			t.Fatalf("GET logs sse: %v", err)
		}
		defer rSSE.Body.Close()
		if rSSE.StatusCode != http.StatusOK {
			t.Fatalf("logs sse status = %d, want 200", rSSE.StatusCode)
		}
		if ct := rSSE.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			t.Fatalf("logs sse Content-Type = %q, want text/event-stream", ct)
		}
		rawSSE, err := io.ReadAll(rSSE.Body)
		if err != nil {
			t.Fatalf("read logs sse: %v", err)
		}
		if !strings.Contains(string(rawSSE), `"line":"live line"`) {
			t.Fatalf("logs sse body missing live line: %q", string(rawSSE))
		}
	})

	// 6. 校验非法参数与路径穿越防护。
	t.Run("validation and method guards", func(t *testing.T) {
		for _, path := range []string{
			"/api/v1/events?since_seq=abc",
			"/api/v1/events?limit=-5",
			"/api/v1/containers/ctr-1/logs?tail=xyz",
			"/api/v1/containers/../logs",
			"/api/v1/containers/..%2Fsecret/logs",
		} {
			resp, err := http.Get(ts.URL + path)
			if err != nil {
				t.Fatalf("GET %s: %v", path, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusNotFound {
				t.Fatalf("GET %s status = %d, want 400/404", path, resp.StatusCode)
			}
		}

		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/overview", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/overview: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("POST status = %d, want 405", resp.StatusCode)
		}
	})
}

func TestWebUISSEDeduplicatesOverlapAndGaplessReplay(t *testing.T) {
	now := time.Date(2027, 1, 1, 15, 0, 0, 0, time.UTC)
	mock := newMockInspector()
	mock.events = []domain.EventRecord{
		{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c1"},
		{ID: "ev-2", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Scheduled", ResourceKind: "Container", ResourceID: "c1"},
	}
	// 在订阅已建立但快照尚未读取前注入 seq=3，确保回放与 live 通道重叠时不会丢事件或重复推送。
	mock.onSnapshot = func() {
		mock.publishEvent(domain.EventRecord{
			ID:           "ev-3",
			Seq:          3,
			Timestamp:    now,
			Type:         domain.EventNormal,
			Reason:       "Started",
			ResourceKind: "Container",
			ResourceID:   "c1",
		})
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 同时携带 since_seq=1 与 limit=1，验证前向无缺口追平不会被小 limit 截断。
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1&since_seq=1&limit=1", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET events sse: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	ev2 := readNextSSEEvent(t, reader)
	ev3 := readNextSSEEvent(t, reader)
	mock.publishEvent(domain.EventRecord{
		ID:           "ev-4",
		Seq:          4,
		Timestamp:    now,
		Type:         domain.EventNormal,
		Reason:       "ReadinessPassed",
		ResourceKind: "Container",
		ResourceID:   "c1",
	})
	ev4 := readNextSSEEvent(t, reader)

	if ev2.Seq != 2 || ev3.Seq != 3 || ev4.Seq != 4 {
		t.Fatalf("expected strictly monotonic gapless seq [2,3,4], got [%d,%d,%d]", ev2.Seq, ev3.Seq, ev4.Seq)
	}
}

type hookedSSEWriter struct {
	header       http.Header
	statusCode   int
	pw           *io.PipeWriter
	flushOnce    sync.Once
	onFirstFlush func(statusCode int)
}

func newHookedSSEWriter(pw *io.PipeWriter, onFirstFlush func(statusCode int)) *hookedSSEWriter {
	return &hookedSSEWriter{
		header:       make(http.Header),
		pw:           pw,
		onFirstFlush: onFirstFlush,
	}
}

func (w *hookedSSEWriter) Header() http.Header {
	return w.header
}

func (w *hookedSSEWriter) WriteHeader(code int) {
	w.statusCode = code
}

func (w *hookedSSEWriter) Write(p []byte) (int, error) {
	return w.pw.Write(p)
}

func (w *hookedSSEWriter) Flush() {
	w.flushOnce.Do(func() {
		if w.onFirstFlush != nil {
			w.onFirstFlush(w.statusCode)
		}
	})
}

func TestWebUISSESubscribesBeforeFlush(t *testing.T) {
	now := time.Date(2027, 1, 1, 15, 30, 0, 0, time.UTC)
	mock := newMockInspector()
	handler := webui.NewHandler(mock)

	pr, pw := io.Pipe()
	defer pr.Close()

	var (
		mu              sync.Mutex
		subCountAtFlush int
		statusAtFlush   int
	)
	writer := newHookedSSEWriter(pw, func(statusCode int) {
		mu.Lock()
		statusAtFlush = statusCode
		subCountAtFlush = mock.subscriberCount()
		mu.Unlock()
		// 模拟客户端收到 200 OK 响应头后立刻触发写操作产生新事件，必须在订阅生效后发布。
		mock.publishEvent(domain.EventRecord{
			ID:           "ev-1",
			Seq:          1,
			Timestamp:    now,
			Type:         domain.EventNormal,
			Reason:       "Created",
			ResourceKind: "Container",
			ResourceID:   "c-race",
		})
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/events?follow=1", nil).WithContext(ctx)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer pw.Close()
		handler.ServeHTTP(writer, req)
	}()

	evCh := make(chan domain.EventRecord, 1)
	errCh := make(chan error, 1)
	go func() {
		ev, err := readNextSSEEventErr(bufio.NewReader(pr))
		if err != nil {
			errCh <- err
			return
		}
		evCh <- ev
	}()

	var gotEvent domain.EventRecord
	select {
	case gotEvent = <-evCh:
	case err := <-errCh:
		cancel()
		<-done
		t.Fatalf("SSE read failed before receiving immediate post-header event: %v", err)
	case <-time.After(1 * time.Second):
		cancel()
		_ = pr.Close()
		<-done
		mu.Lock()
		sc, sub := statusAtFlush, subCountAtFlush
		mu.Unlock()
		t.Fatalf("timed out waiting for immediate post-header event (statusAtFlush=%d, subCountAtFlush=%d)", sc, sub)
	}

	cancel()
	_ = pr.Close()
	<-done

	mu.Lock()
	sc, sub := statusAtFlush, subCountAtFlush
	mu.Unlock()
	if sc != http.StatusOK {
		t.Fatalf("statusAtFlush = %d, want 200", sc)
	}
	if sub != 1 {
		t.Fatalf("subCountAtFlush = %d, want 1 (must subscribe before flushing 200 OK)", sub)
	}
	if gotEvent.Seq != 1 || gotEvent.ResourceID != "c-race" {
		t.Fatalf("got event = %+v, want seq=1 c-race", gotEvent)
	}
}

func TestWebUISSEReplaysWhenSinceSeqZeroExplicit(t *testing.T) {
	now := time.Date(2027, 1, 1, 16, 0, 0, 0, time.UTC)

	t.Run("explicit since_seq=0 replays retained events then streams live", func(t *testing.T) {
		mock := newMockInspector()
		mock.events = []domain.EventRecord{
			{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c1"},
			{ID: "ev-2", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c1"},
		}
		ts := httptest.NewServer(webui.NewHandler(mock))
		defer ts.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		// 同时携带 limit=1 验证显式 since_seq=0 同样执行全量保留窗口无缺口追平。
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1&since_seq=0&limit=1", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET events sse since_seq=0: %v", err)
		}
		defer resp.Body.Close()

		reader := bufio.NewReader(resp.Body)
		ev1 := readNextSSEEvent(t, reader)
		ev2 := readNextSSEEvent(t, reader)
		mock.publishEvent(domain.EventRecord{
			ID:           "ev-3",
			Seq:          3,
			Timestamp:    now.Add(time.Second),
			Type:         domain.EventNormal,
			Reason:       "ReadinessPassed",
			ResourceKind: "Container",
			ResourceID:   "c1",
		})
		ev3 := readNextSSEEvent(t, reader)

		if ev1.Seq != 1 || ev2.Seq != 2 || ev3.Seq != 3 {
			t.Fatalf("expected [1,2,3] for explicit since_seq=0, got [%d,%d,%d]", ev1.Seq, ev2.Seq, ev3.Seq)
		}
	})

	t.Run("omitted since_seq without limit only streams new events", func(t *testing.T) {
		mock := newMockInspector()
		mock.events = []domain.EventRecord{
			{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c1"},
			{ID: "ev-2", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c1"},
		}
		ts := httptest.NewServer(webui.NewHandler(mock))
		defer ts.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET events sse without since_seq: %v", err)
		}
		defer resp.Body.Close()

		mock.publishEvent(domain.EventRecord{
			ID:           "ev-3",
			Seq:          3,
			Timestamp:    now.Add(time.Second),
			Type:         domain.EventNormal,
			Reason:       "ReadinessPassed",
			ResourceKind: "Container",
			ResourceID:   "c1",
		})

		reader := bufio.NewReader(resp.Body)
		ev3 := readNextSSEEvent(t, reader)
		if ev3.Seq != 3 {
			t.Fatalf("expected live-only event seq=3 when since_seq omitted, got seq=%d", ev3.Seq)
		}
	})

	t.Run("explicit since_seq=0 deduplicates overlap during snapshot", func(t *testing.T) {
		mock := newMockInspector()
		mock.events = []domain.EventRecord{
			{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c1"},
			{ID: "ev-2", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c1"},
		}
		mock.onSnapshot = func() {
			mock.publishEvent(domain.EventRecord{
				ID:           "ev-3",
				Seq:          3,
				Timestamp:    now.Add(time.Second),
				Type:         domain.EventNormal,
				Reason:       "ProbeOK",
				ResourceKind: "Container",
				ResourceID:   "c1",
			})
		}
		ts := httptest.NewServer(webui.NewHandler(mock))
		defer ts.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1&since_seq=0", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET events sse since_seq=0 overlap: %v", err)
		}
		defer resp.Body.Close()

		reader := bufio.NewReader(resp.Body)
		ev1 := readNextSSEEvent(t, reader)
		ev2 := readNextSSEEvent(t, reader)
		ev3 := readNextSSEEvent(t, reader)
		mock.publishEvent(domain.EventRecord{
			ID:           "ev-4",
			Seq:          4,
			Timestamp:    now.Add(2 * time.Second),
			Type:         domain.EventNormal,
			Reason:       "ReadinessPassed",
			ResourceKind: "Container",
			ResourceID:   "c1",
		})
		ev4 := readNextSSEEvent(t, reader)

		if ev1.Seq != 1 || ev2.Seq != 2 || ev3.Seq != 3 || ev4.Seq != 4 {
			t.Fatalf("expected strictly monotonic [1,2,3,4], got [%d,%d,%d,%d]", ev1.Seq, ev2.Seq, ev3.Seq, ev4.Seq)
		}
	})
}

func TestControlPlaneAdapterIntegration(t *testing.T) {
	srv, err := controlplane.New(controlplane.Config{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("controlplane.New: %v", err)
	}
	defer srv.Stop()

	_, err = srv.RegisterNode(context.Background(), &apiv1.RegisterNodeReq{
		NodeID:         "node-int-1",
		Address:        "127.0.0.1:19091",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 40960},
		PortRangeStart: 20000,
		PortRangeEnd:   20099,
	})
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	createResp, err := srv.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		Name: "api-server",
		Spec: domain.ContainerSpec{
			Image:     "busybox:latest",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 1024},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}

	ts := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(srv)))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d, want 200", resp.StatusCode)
	}
	var overview struct {
		Nodes      []domain.NodeRecord      `json:"nodes"`
		Containers []domain.ContainerRecord `json:"containers"`
		LatestSeq  uint64                   `json:"latest_seq"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&overview); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	if len(overview.Nodes) != 1 || len(overview.Containers) != 1 || overview.Containers[0].ID != createResp.Container.ID || overview.LatestSeq == 0 {
		t.Fatalf("unexpected overview: %+v", overview)
	}

	logResp, err := http.Get(ts.URL + "/api/v1/containers/does-not-exist/logs")
	if err != nil {
		t.Fatalf("GET missing logs: %v", err)
	}
	logResp.Body.Close()
	if logResp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing logs status = %d, want 404", logResp.StatusCode)
	}
}

func readNextSSEEventErr(reader *bufio.Reader) (domain.EventRecord, error) {
	var dataLine string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return domain.EventRecord{}, err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(trimmed, "data: ") {
			dataLine = strings.TrimPrefix(trimmed, "data: ")
		} else if trimmed == "" && dataLine != "" {
			var ev domain.EventRecord
			if err := json.Unmarshal([]byte(dataLine), &ev); err != nil {
				return domain.EventRecord{}, fmt.Errorf("unmarshal SSE event %q: %w", dataLine, err)
			}
			return ev, nil
		}
	}
}

func readNextSSEEvent(t *testing.T, reader *bufio.Reader) domain.EventRecord {
	t.Helper()
	ev, err := readNextSSEEventErr(reader)
	if err != nil {
		t.Fatalf("read SSE event: %v", err)
	}
	return ev
}

type raftMockInspector struct {
	*mockInspector
	status raft.Status
}

func (r *raftMockInspector) RaftStatus() raft.Status {
	return r.status
}

func TestWebUIFollowerLogsReturns409WithLeaderHint(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	base := newMockInspector()
	base.logEntries = []apiv1.LogEntry{
		{Timestamp: now, Stream: "stdout", Line: "leader log line"},
	}
	mock := &raftMockInspector{
		mockInspector: base,
		status: raft.Status{
			NodeID:        "m2",
			Role:          raft.RoleFollower,
			Term:          3,
			LeaderID:      "m1",
			LeaderAddr:    "127.0.0.1:9090",
			CommitIndex:   12,
			AppliedIndex:  11,
			LastLogIndex:  12,
			SnapshotIndex: 4,
			Peers: []raft.PeerHealth{
				{ID: "m1", Address: "127.0.0.1:9090", MatchIndex: 12, NextIndex: 13, LastAckAt: now, Healthy: true},
				{ID: "m3", Address: "127.0.0.1:9092", MatchIndex: 10, NextIndex: 11, Healthy: false},
			},
		},
	}

	// 编译期断言 ControlPlaneAdapter 实现可选 RaftInspector 接口。
	var _ webui.RaftInspector = (*webui.ControlPlaneAdapter)(nil)

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 1. /api/v1/overview 在 Follower 上保持 200 OK 并返回完整 raft 摘要。
	overviewResp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	defer overviewResp.Body.Close()
	if overviewResp.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d, want 200", overviewResp.StatusCode)
	}
	var overview struct {
		Raft *struct {
			NodeID       string `json:"node_id"`
			Role         string `json:"role"`
			IsLeader     bool   `json:"is_leader"`
			Term         uint64 `json:"term"`
			LeaderID     string `json:"leader_id"`
			LeaderAddr   string `json:"leader_addr"`
			CommitIndex  uint64 `json:"commit_index"`
			AppliedIndex uint64 `json:"applied_index"`
			Peers        []struct {
				ID      string `json:"id"`
				Address string `json:"address"`
				Healthy bool   `json:"healthy"`
			} `json:"peers"`
		} `json:"raft"`
	}
	if err := json.NewDecoder(overviewResp.Body).Decode(&overview); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	if overview.Raft == nil {
		t.Fatalf("overview missing raft summary")
	}
	if overview.Raft.Role != "follower" || overview.Raft.IsLeader || overview.Raft.Term != 3 ||
		overview.Raft.LeaderID != "m1" || overview.Raft.LeaderAddr != "127.0.0.1:9090" ||
		overview.Raft.CommitIndex != 12 || overview.Raft.AppliedIndex != 11 || len(overview.Raft.Peers) != 2 {
		t.Fatalf("unexpected overview raft summary: %+v", overview.Raft)
	}

	// 2. /metrics 在 Follower 上保持 200 OK 并导出 Raft 指标。
	metricsResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", metricsResp.StatusCode)
	}
	rawMetrics, err := io.ReadAll(metricsResp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	metricsBody := string(rawMetrics)
	for _, want := range []string{
		`rail_raft_role{node_id="m2",role="follower"} 1`,
		`rail_raft_role{node_id="m2",role="leader"} 0`,
		`rail_raft_term{node_id="m2"} 3`,
		`rail_raft_commit_index{node_id="m2"} 12`,
		`rail_raft_applied_index{node_id="m2"} 11`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("metrics missing %q\nfull output:\n%s", want, metricsBody)
		}
	}

	// 3. Follower 上普通与 follow=1 日志查询均必须返回 409 Conflict JSON 且携带 Leader 提示，不能透传调用 Agent。
	for _, path := range []string{"/api/v1/containers/c1/logs", "/api/v1/containers/c1/logs?follow=1"} {
		logResp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		var payload struct {
			Error      string `json:"error"`
			LeaderAddr string `json:"leader_addr"`
			LeaderID   string `json:"leader_id"`
		}
		decodeErr := json.NewDecoder(logResp.Body).Decode(&payload)
		logResp.Body.Close()
		if logResp.StatusCode != http.StatusConflict {
			t.Fatalf("GET %s status = %d, want 409", path, logResp.StatusCode)
		}
		if decodeErr != nil {
			t.Fatalf("GET %s decode 409 json: %v", path, decodeErr)
		}
		if payload.LeaderAddr != "127.0.0.1:9090" || payload.LeaderID != "m1" || payload.Error == "" {
			t.Fatalf("GET %s unexpected 409 payload: %+v", path, payload)
		}
	}
	base.mu.Lock()
	calledAgent := base.lastLogReq != nil
	base.mu.Unlock()
	if calledAgent {
		t.Fatalf("follower must not invoke StreamContainerLogs")
	}

	// 4. 校验首页包含 Raft 状态与 Follower 提示元素。
	idxResp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	rawHTML, err := io.ReadAll(idxResp.Body)
	idxResp.Body.Close()
	if err != nil {
		t.Fatalf("read /: %v", err)
	}
	html := string(rawHTML)
	for _, want := range []string{`id="raft-status"`, `id="follower-banner"`, "renderRaft", "409"} {
		if !strings.Contains(html, want) {
			t.Fatalf("dashboard HTML missing raft marker %q", want)
		}
	}

	// 5. 切换为 Leader 后应正常返回 200 OK 日志。
	mock.status.Role = raft.RoleLeader
	leaderLogResp, err := http.Get(ts.URL + "/api/v1/containers/c1/logs")
	if err != nil {
		t.Fatalf("GET leader logs: %v", err)
	}
	defer leaderLogResp.Body.Close()
	if leaderLogResp.StatusCode != http.StatusOK {
		t.Fatalf("leader logs status = %d, want 200", leaderLogResp.StatusCode)
	}
}

func TestWebUIHTTPClientCAEnforcesAllowedOUs(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"a1"}, []string{"127.0.0.1"})
	otherPKI := tlsx.GenerateTestPKI(t, []string{"m-untrusted"}, nil, []string{"127.0.0.1"})

	// 不向 NewHTTPServerTLSConfig 传入 allowedOUs，使合法 CA 签发的 agent 证书可完成 TLS 握手并由 HTTP 中间件返回 403。
	httpTLSCfg, err := tlsx.NewHTTPServerTLSConfig(
		pki.MasterCerts["m1"].CertPath,
		pki.MasterCerts["m1"].KeyPath,
		pki.CACertPath,
	)
	if err != nil {
		t.Fatalf("NewHTTPServerTLSConfig: %v", err)
	}

	mock := newMockInspector()
	handler := webui.RequireClientCertOU(webui.NewHandler(mock), tlsx.RoleCLI, tlsx.RoleMaster)

	ts := httptest.NewUnstartedServer(handler)
	ts.TLS = httpTLSCfg
	ts.StartTLS()
	defer ts.Close()

	makeClient := func(caPath string, kp *tlsx.CertKeyPair) *http.Client {
		t.Helper()
		cfg := tlsx.Config{
			CAFile:     caPath,
			ServerName: "127.0.0.1",
		}
		if kp != nil {
			cfg.CertFile = kp.CertPath
			cfg.KeyFile = kp.KeyPath
		}
		clientTLS, err := tlsx.NewClientTLSConfig(cfg, "")
		if err != nil {
			t.Fatalf("NewClientTLSConfig: %v", err)
		}
		return &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: clientTLS,
			},
			Timeout: 3 * time.Second,
		}
	}

	cliPair := pki.CLICert
	masterPair := pki.MasterCerts["m1"]
	agentPair := pki.AgentCerts["a1"]
	untrustedPair := otherPKI.CLICert

	cases := []struct {
		name       string
		pair       *tlsx.CertKeyPair
		wantStatus int
		wantTLSErr bool
	}{
		{name: "cli cert allowed", pair: &cliPair, wantStatus: http.StatusOK},
		{name: "master cert allowed", pair: &masterPair, wantStatus: http.StatusOK},
		{name: "agent cert forbidden", pair: &agentPair, wantStatus: http.StatusForbidden},
		{name: "missing client cert fails handshake", pair: nil, wantTLSErr: true},
		{name: "untrusted CA cert fails handshake", pair: &untrustedPair, wantTLSErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := makeClient(pki.CACertPath, tc.pair)
			defer client.CloseIdleConnections()
			resp, err := client.Get(ts.URL + "/api/v1/overview")
			if tc.wantTLSErr {
				if err == nil {
					resp.Body.Close()
					t.Fatalf("expected TLS handshake error, got HTTP %d", resp.StatusCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("GET /api/v1/overview: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}

	// 直接调用中间件且无 r.TLS/VerifiedChains 时应 fail-closed 返回 401 Unauthorized。
	t.Run("missing verified cert returns 401", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
		req.TLS = &tls.ConnectionState{}
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})
}

func TestControlPlaneAdapterRaftFollowerLocalRead(t *testing.T) {
	ids := []string{"m1", "m2", "m3"}
	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
	}

	type node struct {
		id     string
		addr   string
		srv    *controlplane.Server
		cancel context.CancelFunc
		done   chan error
	}
	nodes := make([]*node, len(ids))
	t.Cleanup(func() {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			n.cancel()
			n.srv.Stop()
			select {
			case <-n.done:
			case <-time.After(5 * time.Second):
			}
		}
	})

	for i, id := range ids {
		srv, err := controlplane.New(controlplane.Config{
			NodeID:            id,
			Peers:             peers,
			ListenAddr:        listeners[i].Addr().String(),
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: 100 * time.Millisecond,
			LeaseTTL:          5 * time.Second,
			ReconcileInterval: 100 * time.Millisecond,
			SnapshotThreshold: 64,
			// 在全仓 20 包并行 -race 测试下宿主机磁盘 fsync 偶发超过 300ms，适当放宽选举超时避免频繁触发假性 split-vote。
			RaftElectionTimeout:   600 * time.Millisecond,
			RaftHeartbeatInterval: 100 * time.Millisecond,
		})
		if err != nil {
			for j := i; j < len(listeners); j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("controlplane.New(%s): %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])
		nodes[i] = &node{
			id:     id,
			addr:   listeners[i].Addr().String(),
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	// 等待集群选出唯一 Leader、完成 NoOp 屏障激活（可受理线性一致读）且至少有一个 Follower 知晓 Leader 地址。
	var leader, follower *node
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var candLeader, candFollower *node
		for _, n := range nodes {
			st := n.srv.RaftStatus()
			if st.Role == raft.RoleLeader {
				candLeader = n
			} else if st.LeaderAddr != "" && st.LeaderID != "" {
				candFollower = n
			}
		}
		if candLeader != nil && candFollower != nil && candLeader.id == candFollower.srv.RaftStatus().LeaderID {
			if _, err := candLeader.srv.ListNodes(context.Background(), &apiv1.ListNodesReq{}); err == nil {
				leader, follower = candLeader, candFollower
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if leader == nil || follower == nil {
		t.Fatalf("cluster did not elect activated leader + follower in time")
	}

	// 在 Leader 上写入节点与容器记录。
	_, err := leader.srv.RegisterNode(context.Background(), &apiv1.RegisterNodeReq{
		NodeID:         "worker-1",
		Address:        "127.0.0.1:29091",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 40960},
		PortRangeStart: 20000,
		PortRangeEnd:   20099,
	})
	if err != nil {
		t.Fatalf("leader RegisterNode: %v", err)
	}
	createResp, err := leader.srv.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		Name: "web-ha",
		Spec: domain.ContainerSpec{
			Image:     "busybox:latest",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 1024},
		},
	})
	if err != nil {
		t.Fatalf("leader CreateContainer: %v", err)
	}

	// 对外 gRPC ListNodes/ListContainers 在 Follower 上必须继续受 requireLeaderRead 拦截。
	if _, err := follower.srv.ListNodes(context.Background(), &apiv1.ListNodesReq{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower gRPC ListNodes err = %v, want FailedPrecondition", err)
	}
	if _, err := follower.srv.ListContainers(context.Background(), &apiv1.ListContainersReq{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower gRPC ListContainers err = %v, want FailedPrecondition", err)
	}

	ts := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(follower.srv)))
	defer ts.Close()

	// 轮询 Follower /api/v1/overview 直至日志复制应用完成。
	var overview struct {
		Summary struct {
			NodesTotal      int `json:"nodes_total"`
			ContainersTotal int `json:"containers_total"`
		} `json:"summary"`
		Nodes      []domain.NodeRecord      `json:"nodes"`
		Containers []domain.ContainerRecord `json:"containers"`
		Raft       *struct {
			NodeID     string `json:"node_id"`
			Role       string `json:"role"`
			IsLeader   bool   `json:"is_leader"`
			LeaderID   string `json:"leader_id"`
			LeaderAddr string `json:"leader_addr"`
		} `json:"raft"`
	}
	syncDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(syncDeadline) {
		resp, err := http.Get(ts.URL + "/api/v1/overview")
		if err != nil {
			t.Fatalf("GET follower /api/v1/overview: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("follower overview status = %d, want 200", resp.StatusCode)
		}
		err = json.NewDecoder(resp.Body).Decode(&overview)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode follower overview: %v", err)
		}
		if len(overview.Nodes) == 1 && len(overview.Containers) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if overview.Summary.NodesTotal != 1 || overview.Summary.ContainersTotal != 1 ||
		len(overview.Containers) != 1 || overview.Containers[0].ID != createResp.Container.ID {
		t.Fatalf("follower overview did not return replicated local state: %+v", overview)
	}
	if overview.Raft == nil || overview.Raft.Role != "follower" || overview.Raft.IsLeader ||
		overview.Raft.LeaderID != leader.id || overview.Raft.LeaderAddr != leader.addr {
		t.Fatalf("unexpected follower overview raft status: %+v (want leader=%s addr=%s)", overview.Raft, leader.id, leader.addr)
	}

	// Follower /metrics 同样应反映已复制节点/容器与 Raft 角色。
	metricsResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET follower /metrics: %v", err)
	}
	rawMetrics, err := io.ReadAll(metricsResp.Body)
	metricsResp.Body.Close()
	if err != nil {
		t.Fatalf("read follower /metrics: %v", err)
	}
	metricsBody := string(rawMetrics)
	for _, want := range []string{
		fmt.Sprintf(`rail_raft_role{node_id="%s",role="follower"} 1`, follower.id),
		`rail_node_cpu_capacity_millis{node_id="worker-1"} 4000`,
		fmt.Sprintf(`rail_container_restarts_total{container_id="%s",name="web-ha"`, createResp.Container.ID),
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("follower metrics missing %q\nfull output:\n%s", want, metricsBody)
		}
	}

	// Follower 日志查询必须返回 409 Conflict JSON 并附带 leader_addr。
	logResp, err := http.Get(ts.URL + "/api/v1/containers/" + createResp.Container.ID + "/logs")
	if err != nil {
		t.Fatalf("GET follower logs: %v", err)
	}
	var notLeader struct {
		Error      string `json:"error"`
		LeaderID   string `json:"leader_id"`
		LeaderAddr string `json:"leader_addr"`
	}
	decodeErr := json.NewDecoder(logResp.Body).Decode(&notLeader)
	logResp.Body.Close()
	if logResp.StatusCode != http.StatusConflict {
		t.Fatalf("follower logs status = %d, want 409", logResp.StatusCode)
	}
	if decodeErr != nil {
		t.Fatalf("decode follower 409 json: %v", decodeErr)
	}
	if notLeader.LeaderID != leader.id || notLeader.LeaderAddr != leader.addr || notLeader.Error == "" {
		t.Fatalf("unexpected follower 409 payload: %+v (want leader=%s addr=%s)", notLeader, leader.id, leader.addr)
	}
}

type deploymentMockInspector struct {
	*mockInspector
	deployments []domain.DeploymentRecord
}

func (d *deploymentMockInspector) ListDeployments() []domain.DeploymentRecord {
	if d.deployments == nil {
		return nil
	}
	out := make([]domain.DeploymentRecord, len(d.deployments))
	copy(out, d.deployments)
	return out
}

func TestWebUIOverviewAndMetricsDeploymentsAndNodeTaints(t *testing.T) {
	// 编译期断言 ControlPlaneAdapter 实现可选 DeploymentInspector 接口，且 nil 实例安全降级。
	var _ webui.DeploymentInspector = (*webui.ControlPlaneAdapter)(nil)
	if got := webui.NewControlPlaneAdapter(nil).ListDeployments(); got != nil {
		t.Fatalf("nil adapter ListDeployments() = %v, want nil", got)
	}

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	weirdDepName := "api-\"v1\n\\prod"
	base := newMockInspector()
	base.nodes = []domain.NodeRecord{
		{
			ID:           "node-gpu",
			Address:      "10.0.1.1:9091",
			Connectivity: domain.NodeReady,
			Capacity:     domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 40960},
			Taints: []domain.Taint{
				{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule},
				{Key: "maintenance", Effect: domain.TaintEffectNoExecute},
			},
			LastHeartbeat: now,
		},
		{
			ID:           "node-plain",
			Address:      "10.0.1.2:9091",
			Connectivity: domain.NodeReady,
			Capacity:     domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 4096, DiskMB: 20480},
			Taints: []domain.Taint{
				{Key: "spot", Value: "yes", Effect: domain.TaintEffectPreferNoSchedule},
			},
			LastHeartbeat: now,
		},
	}

	// 故意按 dep-b 在前的逆序传入，验证 /api/v1/overview 与 /metrics 均按 Deployment ID 稳定排序。
	mock := &deploymentMockInspector{
		mockInspector: base,
		deployments: []domain.DeploymentRecord{
			{
				ID:              "dep-b",
				Name:            "worker",
				Replicas:        2,
				Paused:          true,
				CurrentRevision: 1,
				Strategy:        domain.DeploymentStrategy{Type: domain.StrategyRecreate},
				Status: domain.DeploymentStatus{
					ObservedRevision:    1,
					Replicas:            1,
					UpdatedReplicas:     1,
					ReadyReplicas:       1,
					AvailableReplicas:   1,
					UnavailableReplicas: 1,
				},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:              "dep-a",
				Name:            weirdDepName,
				Replicas:        3,
				CurrentRevision: 4,
				Strategy:        domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate}.Normalized(),
				Status: domain.DeploymentStatus{
					ObservedRevision:    4,
					Replicas:            3,
					UpdatedReplicas:     3,
					ReadyReplicas:       2,
					AvailableReplicas:   2,
					UnavailableReplicas: 1,
				},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 1. 校验 /api/v1/overview 返回 deployments_total、确定性排序的 deployments 与 nodes[].taints。
	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		Summary struct {
			DeploymentsTotal int `json:"deployments_total"`
		} `json:"summary"`
		Nodes       []domain.NodeRecord       `json:"nodes"`
		Deployments []domain.DeploymentRecord `json:"deployments"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	if payload.Summary.DeploymentsTotal != 2 {
		t.Fatalf("summary.deployments_total = %d, want 2", payload.Summary.DeploymentsTotal)
	}
	if len(payload.Deployments) != 2 || payload.Deployments[0].ID != "dep-a" || payload.Deployments[1].ID != "dep-b" {
		t.Fatalf("deployments not deterministically sorted by ID: %+v", payload.Deployments)
	}
	if payload.Deployments[0].Status.ReadyReplicas != 2 || payload.Deployments[0].Replicas != 3 || !payload.Deployments[1].Paused {
		t.Fatalf("unexpected deployment payloads: %+v", payload.Deployments)
	}
	if len(payload.Nodes) != 2 || len(payload.Nodes[0].Taints) != 2 || payload.Nodes[0].Taints[0].Key != "gpu" ||
		payload.Nodes[0].Taints[1].Effect != domain.TaintEffectNoExecute || len(payload.Nodes[1].Taints) != 1 {
		t.Fatalf("unexpected nodes[].taints: %+v", payload.Nodes)
	}

	// 2. 校验 /metrics 导出 4 项 Deployment 指标、标签转义与按 ID 确定性排序。
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", mResp.StatusCode)
	}
	rawMetrics, err := io.ReadAll(mResp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	body := string(rawMetrics)
	escapedDepName := `api-\"v1\n\\prod`
	for _, want := range []string{
		"# TYPE rail_deployments_total gauge\nrail_deployments_total 2\n",
		fmt.Sprintf(`rail_deployment_replicas_desired{deployment_id="dep-a",name="%s"} 3`, escapedDepName),
		`rail_deployment_replicas_desired{deployment_id="dep-b",name="worker"} 2`,
		fmt.Sprintf(`rail_deployment_replicas_ready{deployment_id="dep-a",name="%s"} 2`, escapedDepName),
		`rail_deployment_replicas_ready{deployment_id="dep-b",name="worker"} 1`,
		fmt.Sprintf(`rail_deployment_replicas_updated{deployment_id="dep-a",name="%s"} 3`, escapedDepName),
		`rail_deployment_replicas_updated{deployment_id="dep-b",name="worker"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q\nfull output:\n%s", want, body)
		}
	}
	idxA := strings.Index(body, `rail_deployment_replicas_desired{deployment_id="dep-a"`)
	idxB := strings.Index(body, `rail_deployment_replicas_desired{deployment_id="dep-b"`)
	if idxA < 0 || idxB < 0 || idxA > idxB {
		t.Fatalf("expected dep-a before dep-b in metrics (idxA=%d, idxB=%d)", idxA, idxB)
	}

	// 3. 校验真实 ControlPlaneAdapter 经 SnapshotDeployments 打通 overview 与 metrics。
	t.Run("controlplane adapter exposes deployments", func(t *testing.T) {
		srv, err := controlplane.New(controlplane.Config{DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("controlplane.New: %v", err)
		}
		defer srv.Stop()

		created, err := srv.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{
			Name:     "web-adapter",
			Replicas: 2,
			Template: domain.ContainerSpec{
				Image:     "busybox:latest",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 128},
			},
		})
		if err != nil {
			t.Fatalf("CreateDeployment: %v", err)
		}
		adapterTS := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(srv)))
		defer adapterTS.Close()

		aResp, err := http.Get(adapterTS.URL + "/api/v1/overview")
		if err != nil {
			t.Fatalf("GET adapter overview: %v", err)
		}
		defer aResp.Body.Close()
		var ov struct {
			Summary struct {
				DeploymentsTotal int `json:"deployments_total"`
			} `json:"summary"`
			Deployments []domain.DeploymentRecord `json:"deployments"`
		}
		if err := json.NewDecoder(aResp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode adapter overview: %v", err)
		}
		if ov.Summary.DeploymentsTotal != 1 || len(ov.Deployments) != 1 || ov.Deployments[0].ID != created.Deployment.ID {
			t.Fatalf("unexpected adapter overview deployments: %+v", ov)
		}
	})
}

func TestWebUIInspectorWithoutDeploymentSupportDegradesGracefully(t *testing.T) {
	// mockInspector 仅实现 ClusterInspector，未实现 DeploymentInspector。
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read overview: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d, want 200", resp.StatusCode)
	}
	rawStr := string(raw)
	// 确认 JSON 中显式输出非 null 空数组 [] 而非 null 或缺失字段。
	if !strings.Contains(rawStr, `"deployments":[]`) {
		t.Fatalf("expected non-nil empty deployments array in overview JSON, got: %s", rawStr)
	}
	var payload struct {
		Summary struct {
			DeploymentsTotal int `json:"deployments_total"`
		} `json:"summary"`
		Deployments []domain.DeploymentRecord `json:"deployments"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal overview: %v", err)
	}
	if payload.Summary.DeploymentsTotal != 0 || payload.Deployments == nil || len(payload.Deployments) != 0 {
		t.Fatalf("unexpected degraded overview payload: %+v", payload)
	}

	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mRaw, err := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", mResp.StatusCode)
	}
	mBody := string(mRaw)
	for _, want := range []string{
		"rail_deployments_total 0\n",
		"# TYPE rail_deployment_replicas_desired gauge\n",
		"# TYPE rail_deployment_replicas_ready gauge\n",
		"# TYPE rail_deployment_replicas_updated gauge\n",
	} {
		if !strings.Contains(mBody, want) {
			t.Fatalf("degraded metrics missing %q\nfull output:\n%s", want, mBody)
		}
	}
}

func TestWebUIIndexHTMLContainsReadOnlyDeploymentsSection(t *testing.T) {
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	html := string(raw)

	for _, want := range []string{
		`id="kpi-deployments"`,
		`id="deployments-panel"`,
		`id="deployments-tbody"`,
		"renderDeployments",
		"node.taints",
		"taints-cell",
		"Ready / Updated / Desired",
		"Strategy",
		"Revision",
		"observed >= (dep.current_revision || 0) && replicas === desired && ready >= desired && updated >= desired",
		`effect ? ":" + effect : ""`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("dashboard HTML missing marker %q", want)
		}
	}

	// 校验 Deployments 面板本身严格只读，不包含任何表单或写操作控件。
	panelStart := strings.Index(html, `id="deployments-panel"`)
	panelEnd := strings.Index(html[panelStart:], "</section>")
	if panelStart < 0 || panelEnd <= 0 {
		t.Fatalf("failed to locate deployments-panel boundaries")
	}
	panelHTML := html[panelStart : panelStart+panelEnd]
	for _, forbidden := range []string{"<form", "<button", "<input", "<select", "<textarea"} {
		if strings.Contains(strings.ToLower(panelHTML), forbidden) {
			t.Fatalf("deployments panel must be strictly read-only, found %q", forbidden)
		}
	}

	// 校验整页脚本不含任何 POST/PUT/DELETE 写请求或非只读 API。
	lowerHTML := strings.ToLower(html)
	for _, forbidden := range []string{
		`method: "post"`, `method: 'post'`,
		`method: "put"`, `method: 'put'`,
		`method: "delete"`, `method: 'delete'`,
		`method:"post"`, `method:'post'`,
		"/api/v1/deployments",
		"/api/v1/taints",
	} {
		if strings.Contains(lowerHTML, forbidden) {
			t.Fatalf("dashboard HTML contains forbidden write pattern %q", forbidden)
		}
	}
}

type namespaceMockInspector struct {
	*mockInspector
	namespaces  []domain.NamespaceRecord
	deployments []domain.DeploymentRecord
}

func (n *namespaceMockInspector) ListNamespaces() []domain.NamespaceRecord {
	if n.namespaces == nil {
		return nil
	}
	out := make([]domain.NamespaceRecord, len(n.namespaces))
	copy(out, n.namespaces)
	return out
}

func (n *namespaceMockInspector) ListDeployments() []domain.DeploymentRecord {
	if n.deployments == nil {
		return nil
	}
	out := make([]domain.DeploymentRecord, len(n.deployments))
	copy(out, n.deployments)
	return out
}

func TestWebUIOverviewNamespaceFilter(t *testing.T) {
	now := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	base := newMockInspector()
	base.nodes = []domain.NodeRecord{
		{
			ID:            "node-1",
			Address:       "10.0.0.1:9091",
			Connectivity:  domain.NodeReady,
			Capacity:      domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 40960},
			Allocated:     domain.ResourceSpec{CPUMillis: 1200, MemoryMB: 2048, DiskMB: 4096},
			LastHeartbeat: now,
		},
	}
	base.containers = []domain.ContainerRecord{
		{
			ID:           "ctr-a1",
			Namespace:    "team-a",
			Name:         "api-a",
			NodeID:       "node-1",
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualRunning,
			Ready:        true,
			RestartCount: 2,
		},
		{
			ID:           "ctr-a2",
			Namespace:    "team-a",
			Name:         "job-a",
			NodeID:       "node-1",
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualPending,
			Ready:        false,
			RestartCount: 1,
		},
		{
			ID:           "ctr-b1",
			Namespace:    "team-b",
			Name:         "web-b",
			NodeID:       "node-1",
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualFailed,
			Ready:        false,
			RestartCount: 5,
		},
		{
			ID:           "ctr-legacy",
			Namespace:    "",
			Name:         "legacy-default",
			NodeID:       "node-1",
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualRunning,
			Ready:        true,
			RestartCount: 0,
		},
	}
	base.stats["ctr-a1"] = domain.ContainerStats{ContainerID: "ctr-a1", CPUPercent: 12.5, MemoryBytes: 1024}
	base.stats["ctr-b1"] = domain.ContainerStats{ContainerID: "ctr-b1", CPUPercent: 55.0, MemoryBytes: 4096}
	base.events = []domain.EventRecord{
		{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "NodeRegistered", ResourceKind: "Node", ResourceID: "node-1", Namespace: ""},
		{ID: "ev-2", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "ctr-a1", Namespace: "team-a"},
		{ID: "ev-3", Seq: 3, Timestamp: now, Type: domain.EventWarning, Reason: "Failed", ResourceKind: "Container", ResourceID: "ctr-b1", Namespace: "team-b"},
		{ID: "ev-4", Seq: 4, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "ctr-legacy", Namespace: "default"},
	}

	mock := &namespaceMockInspector{
		mockInspector: base,
		namespaces: []domain.NamespaceRecord{
			{Name: "team-b", Version: 1, CreatedAt: now, UpdatedAt: now},
			{Name: "default", Version: 1, CreatedAt: now, UpdatedAt: now},
			{
				Name:    "team-a",
				Version: 2,
				HardQuota: &domain.ResourceQuotaSpec{
					CPUMillis:     2000,
					MemoryMB:      4096,
					MaxContainers: 10,
				},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		deployments: []domain.DeploymentRecord{
			{ID: "dep-b", Namespace: "team-b", Name: "web-b", Replicas: 1},
			{ID: "dep-a", Namespace: "team-a", Name: "api-a", Replicas: 2},
			{ID: "dep-legacy", Namespace: "", Name: "legacy-dep", Replicas: 1},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 1. 无筛选返回全部资源与按 Name 排序的 namespaces。
	t.Run("unfiltered overview includes sorted namespaces", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=")
		if err != nil {
			t.Fatalf("GET unfiltered overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode overview: %v", err)
		}
		if len(ov.Namespaces) != 3 || ov.Namespaces[0].Name != "default" || ov.Namespaces[1].Name != "team-a" || ov.Namespaces[2].Name != "team-b" {
			t.Fatalf("namespaces not sorted by name: %+v", ov.Namespaces)
		}
		if ov.Summary.ContainersTotal != 4 || ov.Summary.DeploymentsTotal != 3 || ov.Summary.TotalRestarts != 8 || len(ov.Events) != 4 {
			t.Fatalf("unexpected unfiltered summary/events: summary=%+v events=%d", ov.Summary, len(ov.Events))
		}
	})

	// 2. ?namespace=team-a 精确过滤工作负载、KPI 与事件，同时保留全局 Nodes 与完整 Namespaces 列表。
	t.Run("namespace=team-a filters workloads kpis and events while keeping nodes and namespaces", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=team-a")
		if err != nil {
			t.Fatalf("GET team-a overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode team-a overview: %v", err)
		}
		if len(ov.Namespaces) != 3 {
			t.Fatalf("expected full namespaces list preserved, got %+v", ov.Namespaces)
		}
		if ov.Summary.NodesTotal != 1 || ov.Summary.NodesReady != 1 || ov.Summary.CPUCapacityMillis != 4000 || ov.Summary.CPUAllocatedMillis != 1200 {
			t.Fatalf("nodes KPI must stay cluster-wide: %+v", ov.Summary)
		}
		if ov.Summary.ContainersTotal != 2 || ov.Summary.ContainersRunning != 1 || ov.Summary.ContainersReady != 1 ||
			ov.Summary.ContainersPending != 1 || ov.Summary.ContainersFailed != 0 || ov.Summary.TotalRestarts != 3 || ov.Summary.DeploymentsTotal != 1 {
			t.Fatalf("unexpected team-a container/deployment KPIs: %+v", ov.Summary)
		}
		if len(ov.Containers) != 2 || ov.Containers[0].ID != "ctr-a1" || ov.Containers[1].ID != "ctr-a2" {
			t.Fatalf("unexpected filtered containers: %+v", ov.Containers)
		}
		if len(ov.Deployments) != 1 || ov.Deployments[0].ID != "dep-a" {
			t.Fatalf("unexpected filtered deployments: %+v", ov.Deployments)
		}
		if len(ov.Events) != 1 || ov.Events[0].ID != "ev-2" || ov.LatestSeq != 2 {
			t.Fatalf("expected only team-a event ev-2, got events=%+v latest_seq=%d", ov.Events, ov.LatestSeq)
		}
		if _, leaked := ov.Stats["ctr-b1"]; leaked {
			t.Fatalf("expected team-b stats excluded when filtering team-a, got %+v", ov.Stats)
		}
		if ov.Stats["ctr-a1"].CPUPercent != 12.5 {
			t.Fatalf("expected team-a stats preserved, got %+v", ov.Stats)
		}
	})

	// 3. ?namespace=default 匹配空 Namespace 的历史容器/Deployment，但排除空 Namespace 集群级事件。
	t.Run("namespace=default normalizes workloads and excludes empty-namespace cluster events", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=default")
		if err != nil {
			t.Fatalf("GET default overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode default overview: %v", err)
		}
		if len(ov.Containers) != 1 || ov.Containers[0].ID != "ctr-legacy" {
			t.Fatalf("expected legacy container matched under default, got %+v", ov.Containers)
		}
		if len(ov.Deployments) != 1 || ov.Deployments[0].ID != "dep-legacy" {
			t.Fatalf("expected legacy deployment matched under default, got %+v", ov.Deployments)
		}
		if len(ov.Events) != 1 || ov.Events[0].ID != "ev-4" {
			t.Fatalf("expected cluster event ev-1 excluded from default, got %+v", ov.Events)
		}
	})

	// 4. 不存在的 Namespace 返回非 nil 空数组 []。
	t.Run("unknown namespace returns empty non-null arrays", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=no-such-ns")
		if err != nil {
			t.Fatalf("GET unknown ns overview: %v", err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read unknown ns overview: %v", err)
		}
		rawStr := string(raw)
		for _, want := range []string{`"containers":[]`, `"deployments":[]`, `"events":[]`} {
			if !strings.Contains(rawStr, want) {
				t.Fatalf("expected %s in JSON, got %s", want, rawStr)
			}
		}
	})

	// 5. 未实现 NamespaceInspector 的旧桩返回 "namespaces":[]。
	t.Run("inspector without NamespaceInspector degrades to empty namespaces array", func(t *testing.T) {
		plainTS := httptest.NewServer(webui.NewHandler(newMockInspector()))
		defer plainTS.Close()
		resp, err := http.Get(plainTS.URL + "/api/v1/overview")
		if err != nil {
			t.Fatalf("GET plain overview: %v", err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read plain overview: %v", err)
		}
		if !strings.Contains(string(raw), `"namespaces":[]`) {
			t.Fatalf("expected non-null empty namespaces array, got %s", string(raw))
		}
	})
}

func TestWebUIEventsNamespaceFilterAndSSE(t *testing.T) {
	now := time.Date(2027, 1, 2, 14, 30, 0, 0, time.UTC)
	mock := newMockInspector()
	mock.events = []domain.EventRecord{
		{ID: "ev-cluster", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "LeaderElected", ResourceKind: "Cluster", ResourceID: "raft", Namespace: ""},
		{ID: "ev-a-1", Seq: 2, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c-a", Namespace: "team-a"},
		{ID: "ev-b-1", Seq: 3, Timestamp: now, Type: domain.EventWarning, Reason: "Failed", ResourceKind: "Container", ResourceID: "c-b", Namespace: "team-b"},
		{ID: "ev-def", Seq: 4, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c-d", Namespace: "default"},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 1. 快照接口按 namespace=team-a 精确过滤。
	resp, err := http.Get(ts.URL + "/api/v1/events?namespace=team-a")
	if err != nil {
		t.Fatalf("GET events?namespace=team-a: %v", err)
	}
	var snap struct {
		Events    []domain.EventRecord `json:"events"`
		LatestSeq uint64               `json:"latest_seq"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		resp.Body.Close()
		t.Fatalf("decode events snapshot: %v", err)
	}
	resp.Body.Close()
	if len(snap.Events) != 1 || snap.Events[0].ID != "ev-a-1" || snap.LatestSeq != 2 {
		t.Fatalf("unexpected team-a events snapshot: %+v", snap)
	}

	// 2. SSE follow=1&namespace=team-a&since_seq=0 仅回放与推送 team-a，排除 team-b 与空 Namespace 集群事件。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/events?follow=1&namespace=team-a&since_seq=0", nil)
	if err != nil {
		t.Fatalf("new sse request: %v", err)
	}
	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET events sse namespace=team-a: %v", err)
	}
	defer sseResp.Body.Close()

	reader := bufio.NewReader(sseResp.Body)
	gotReplay := readNextSSEEvent(t, reader)
	if gotReplay.ID != "ev-a-1" || gotReplay.Namespace != "team-a" {
		t.Fatalf("unexpected replayed SSE event: %+v", gotReplay)
	}

	// 先发布空 Namespace 集群事件与其他租户事件，再发布目标租户事件；流中只能收到 seq=7 的 team-a 事件。
	mock.publishEvent(domain.EventRecord{ID: "ev-cluster-live", Seq: 5, Timestamp: now, Type: domain.EventNormal, Reason: "NodeHeartbeat", ResourceKind: "Node", ResourceID: "n1", Namespace: ""})
	mock.publishEvent(domain.EventRecord{ID: "ev-b-live", Seq: 6, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c-b", Namespace: "team-b"})
	mock.publishEvent(domain.EventRecord{ID: "ev-a-live", Seq: 7, Timestamp: now, Type: domain.EventNormal, Reason: "ReadinessPassed", ResourceKind: "Container", ResourceID: "c-a", Namespace: "team-a"})

	gotLive := readNextSSEEvent(t, reader)
	if gotLive.ID != "ev-a-live" || gotLive.Seq != 7 {
		t.Fatalf("expected only team-a live event seq=7, got %+v", gotLive)
	}

	// 3. namespace=default SSE 同样必须排除空 Namespace 的集群级事件。
	ctxDef, cancelDef := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelDef()
	reqDef, err := http.NewRequestWithContext(ctxDef, http.MethodGet, ts.URL+"/api/v1/events?follow=1&namespace=default", nil)
	if err != nil {
		t.Fatalf("new default sse request: %v", err)
	}
	sseDefResp, err := http.DefaultClient.Do(reqDef)
	if err != nil {
		t.Fatalf("GET events sse namespace=default: %v", err)
	}
	defer sseDefResp.Body.Close()

	defReader := bufio.NewReader(sseDefResp.Body)
	mock.publishEvent(domain.EventRecord{ID: "ev-cluster-def", Seq: 8, Timestamp: now, Type: domain.EventNormal, Reason: "LeaderTick", ResourceKind: "Cluster", ResourceID: "raft", Namespace: ""})
	mock.publishEvent(domain.EventRecord{ID: "ev-def-live", Seq: 9, Timestamp: now, Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c-d", Namespace: "default"})

	gotDefLive := readNextSSEEvent(t, defReader)
	if gotDefLive.ID != "ev-def-live" || gotDefLive.Seq != 9 {
		t.Fatalf("expected empty-namespace cluster event excluded for default SSE, got %+v", gotDefLive)
	}
}

func TestWebUIMetricsNamespaceGaugesBackwardCompatible(t *testing.T) {
	now := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	weirdNS := "ns-\"q\n\\x"
	escapedWeirdNS := `ns-\"q\n\\x`
	base := newMockInspector()
	base.containers = []domain.ContainerRecord{
		{ID: "c-1", Namespace: "team-a", Name: "api", NodeID: "n1", DesiredState: domain.DesiredRunning, ActualState: domain.ActualRunning, Ready: true, RestartCount: 1},
		{ID: "c-2", Namespace: "team-a", Name: "worker", NodeID: "n1", DesiredState: domain.DesiredRunning, ActualState: domain.ActualRunning, Ready: true},
		{ID: "c-3", Namespace: "", Name: "legacy", NodeID: "n1", DesiredState: domain.DesiredRunning, ActualState: domain.ActualRunning, Ready: true},
		{ID: "c-4", Namespace: weirdNS, Name: "special", NodeID: "n1", DesiredState: domain.DesiredRunning, ActualState: domain.ActualRunning, Ready: true},
	}
	base.stats["c-1"] = domain.ContainerStats{ContainerID: "c-1", CPUPercent: 10.0, MemoryBytes: 2048}
	base.events = []domain.EventRecord{
		{ID: "ev-1", Seq: 1, Timestamp: now, Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c-1", Namespace: "team-a"},
	}

	mock := &namespaceMockInspector{
		mockInspector: base,
		namespaces: []domain.NamespaceRecord{
			{Name: "team-a", HardQuota: &domain.ResourceQuotaSpec{CPUMillis: 1500, MemoryMB: 2048, MaxContainers: 0}},
			{Name: "team-empty"},
			{Name: weirdNS, HardQuota: &domain.ResourceQuotaSpec{CPUMillis: 500, MemoryMB: 1024, MaxContainers: 4}},
		},
		deployments: []domain.DeploymentRecord{
			{ID: "dep-1", Namespace: "team-a", Name: "api", Replicas: 2},
			{ID: "dep-2", Namespace: "", Name: "legacy-dep", Replicas: 1},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	body := string(raw)

	for _, want := range []string{
		// 既有指标标签集合保持向后兼容，绝不添加 namespace 标签破坏既有告警。
		`rail_container_cpu_percent{container_id="c-1",name="api",node_id="n1"} 10`,
		`rail_events_total{reason="Created",type="Normal"} 1`,
		`rail_deployment_replicas_desired{deployment_id="dep-1",name="api"} 2`,
		// 新增多租户指标。
		"# TYPE rail_namespaces_total gauge\nrail_namespaces_total 3\n",
		`rail_namespace_containers_total{namespace="default"} 1`,
		`rail_namespace_containers_total{namespace="team-a"} 2`,
		`rail_namespace_containers_total{namespace="team-empty"} 0`,
		fmt.Sprintf(`rail_namespace_containers_total{namespace="%s"} 1`, escapedWeirdNS),
		`rail_namespace_deployments_total{namespace="default"} 1`,
		`rail_namespace_deployments_total{namespace="team-a"} 1`,
		`rail_namespace_deployments_total{namespace="team-empty"} 0`,
		fmt.Sprintf(`rail_namespace_deployments_total{namespace="%s"} 0`, escapedWeirdNS),
		`rail_namespace_quota_cpu_millis{namespace="team-a"} 1500`,
		`rail_namespace_quota_memory_mb{namespace="team-a"} 2048`,
		`rail_namespace_quota_max_containers{namespace="team-a"} 0`,
		fmt.Sprintf(`rail_namespace_quota_cpu_millis{namespace="%s"} 500`, escapedWeirdNS),
		fmt.Sprintf(`rail_namespace_quota_memory_mb{namespace="%s"} 1024`, escapedWeirdNS),
		fmt.Sprintf(`rail_namespace_quota_max_containers{namespace="%s"} 4`, escapedWeirdNS),
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q\nfull output:\n%s", want, body)
		}
	}
	if strings.Contains(body, `rail_namespace_quota_cpu_millis{namespace="team-empty"}`) {
		t.Fatalf("namespace without HardQuota must not emit quota metrics:\n%s", body)
	}
	// 验证按转义后的 namespace 字典序输出：'d' (default) < 'n' (ns-...) < 't' (team-a) < 't' (team-empty)。
	idxDef := strings.Index(body, `rail_namespace_containers_total{namespace="default"}`)
	idxWeird := strings.Index(body, fmt.Sprintf(`rail_namespace_containers_total{namespace="%s"}`, escapedWeirdNS))
	idxA := strings.Index(body, `rail_namespace_containers_total{namespace="team-a"}`)
	idxE := strings.Index(body, `rail_namespace_containers_total{namespace="team-empty"}`)
	if !(idxDef < idxWeird && idxWeird < idxA && idxA < idxE) {
		t.Fatalf("namespace container metrics not sorted deterministically: def=%d weird=%d team-a=%d team-empty=%d", idxDef, idxWeird, idxA, idxE)
	}
	qWeird := strings.Index(body, fmt.Sprintf(`rail_namespace_quota_cpu_millis{namespace="%s"}`, escapedWeirdNS))
	qA := strings.Index(body, `rail_namespace_quota_cpu_millis{namespace="team-a"}`)
	if !(qWeird >= 0 && qA > qWeird) {
		t.Fatalf("namespace quota metrics not sorted deterministically: weird=%d team-a=%d", qWeird, qA)
	}
}

func TestControlPlaneAdapterListNamespacesLeaderAndFollower(t *testing.T) {
	// 编译期断言 ControlPlaneAdapter 实现可选 NamespaceInspector 接口，且 nil 实例安全降级。
	var _ webui.NamespaceInspector = (*webui.ControlPlaneAdapter)(nil)
	if got := webui.NewControlPlaneAdapter(nil).ListNamespaces(); got != nil {
		t.Fatalf("nil adapter ListNamespaces() = %v, want nil", got)
	}

	t.Run("single-node leader", func(t *testing.T) {
		srv, err := controlplane.New(controlplane.Config{DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("controlplane.New: %v", err)
		}
		defer srv.Stop()

		_, err = srv.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{
			Name:      "team-alpha",
			HardQuota: &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 4096, MaxContainers: 5},
		})
		if err != nil {
			t.Fatalf("CreateNamespace: %v", err)
		}
		adapter := webui.NewControlPlaneAdapter(srv)
		nsList := adapter.ListNamespaces()
		if len(nsList) < 2 || nsList[0].Name != "default" || nsList[1].Name != "team-alpha" {
			t.Fatalf("unexpected leader namespaces: %+v", nsList)
		}
		if nsList[1].HardQuota == nil || nsList[1].HardQuota.CPUMillis != 2000 {
			t.Fatalf("expected team-alpha HardQuota preserved: %+v", nsList[1])
		}
	})

	t.Run("raft follower reads replicated namespaces locally", func(t *testing.T) {
		ids := []string{"m1", "m2", "m3"}
		listeners := make([]net.Listener, len(ids))
		peers := make([]raft.Peer, len(ids))
		for i, id := range ids {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen %s: %v", id, err)
			}
			listeners[i] = lis
			peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
		}

		type node struct {
			id     string
			srv    *controlplane.Server
			cancel context.CancelFunc
			done   chan error
		}
		nodes := make([]*node, len(ids))
		t.Cleanup(func() {
			for _, n := range nodes {
				if n == nil {
					continue
				}
				n.cancel()
				n.srv.Stop()
				select {
				case <-n.done:
				case <-time.After(5 * time.Second):
				}
			}
		})

		for i, id := range ids {
			srv, err := controlplane.New(controlplane.Config{
				NodeID:                id,
				Peers:                 peers,
				ListenAddr:            listeners[i].Addr().String(),
				DataDir:               t.TempDir(),
				Strategy:              domain.StrategyBinPack,
				HeartbeatInterval:     100 * time.Millisecond,
				LeaseTTL:              5 * time.Second,
				ReconcileInterval:     100 * time.Millisecond,
				SnapshotThreshold:     64,
				RaftElectionTimeout:   600 * time.Millisecond,
				RaftHeartbeatInterval: 100 * time.Millisecond,
			})
			if err != nil {
				for j := i; j < len(listeners); j++ {
					_ = listeners[j].Close()
				}
				t.Fatalf("controlplane.New(%s): %v", id, err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func(s *controlplane.Server, l net.Listener) {
				done <- s.ServeListener(ctx, l)
			}(srv, listeners[i])
			nodes[i] = &node{id: id, srv: srv, cancel: cancel, done: done}
		}

		var leader, follower *node
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			var candLeader, candFollower *node
			for _, n := range nodes {
				st := n.srv.RaftStatus()
				if st.Role == raft.RoleLeader {
					candLeader = n
				} else if st.LeaderAddr != "" && st.LeaderID != "" {
					candFollower = n
				}
			}
			if candLeader != nil && candFollower != nil && candLeader.id == candFollower.srv.RaftStatus().LeaderID {
				if _, err := candLeader.srv.ListNodes(context.Background(), &apiv1.ListNodesReq{}); err == nil {
					leader, follower = candLeader, candFollower
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		if leader == nil || follower == nil {
			t.Fatalf("cluster did not elect activated leader + follower in time")
		}

		_, err := leader.srv.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{
			Name:      "team-raft",
			HardQuota: &domain.ResourceQuotaSpec{CPUMillis: 1000, MemoryMB: 2048, MaxContainers: 3},
		})
		if err != nil {
			t.Fatalf("leader CreateNamespace: %v", err)
		}

		followerAdapter := webui.NewControlPlaneAdapter(follower.srv)
		syncDeadline := time.Now().Add(10 * time.Second)
		found := false
		for time.Now().Before(syncDeadline) {
			for _, ns := range followerAdapter.ListNamespaces() {
				if ns.Name == "team-raft" && ns.HardQuota != nil && ns.HardQuota.MaxContainers == 3 {
					found = true
					break
				}
			}
			if found {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !found {
			t.Fatalf("follower ListNamespaces did not observe replicated team-raft: %+v", followerAdapter.ListNamespaces())
		}
	})
}

func TestWebUIIndexHTMLNamespaceControlsAndReadOnly(t *testing.T) {
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /: %v", err)
	}
	html := string(raw)

	if got := strings.Count(html, `id="namespace-select"`); got != 1 {
		t.Fatalf("expected exactly 1 #namespace-select control, got %d", got)
	}
	if got := strings.Count(html, "</form>"); got != 1 {
		t.Fatalf("expected only 1 read-only filter </form>, got %d", got)
	}
	// Deployments、Services、Containers 与 Events 四张资源表各包含 1 列 Namespace 表头。
	if got := strings.Count(html, "<th>Namespace</th>"); got != 4 {
		t.Fatalf("expected 4 Namespace table headers (Deployments/Services/Containers/Events), got %d", got)
	}
	for _, want := range []string{
		`aria-label="Namespace 筛选"`,
		`全部 Namespace`,
		"selectedNamespace",
		"renderNamespaceOptions",
		"eventsReqSeq",
		"if (state.eventsReqSeq !== evReqSeq) return false;",
		"const applied = await fetchFilteredEvents();",
		`if (!applied || state.overviewReqSeq !== reqSeq) return;`,
		`if (!applied) return;`,
		"state.eventsReqSeq += 1;",
		"state.overviewSeq = 0;",
		`makeEmptyRow(6,`,
		`makeEmptyRow(12,`,
		`makeEmptyRow(8,`,
		`if (filter.namespace && (ev.namespace || "") !== filter.namespace) return false;`,
		`encodeURIComponent(state.selectedNamespace)`,
		`dep.namespace || "default"`,
		`c.namespace || "default"`,
		`ev.namespace || "-"`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("dashboard HTML missing namespace marker %q", want)
		}
	}
	lowerHTML := strings.ToLower(html)
	for _, forbidden := range []string{
		"innerhtml",
		"outerhtml",
		"document.write",
		"/api/v1/namespaces",
		"createnamespace",
		"deletenamespace",
		"updatenamespace",
		`method: "post"`,
		`method: "put"`,
		`method: "delete"`,
		`method: "patch"`,
	} {
		if strings.Contains(lowerHTML, forbidden) {
			t.Fatalf("dashboard HTML contains forbidden marker %q", forbidden)
		}
	}
}

type serviceMockInspector struct {
	*namespaceMockInspector
	services  []domain.ServiceRecord
	endpoints []domain.EndpointsRecord
}

func (s *serviceMockInspector) ListServices() []domain.ServiceRecord {
	if s.services == nil {
		return nil
	}
	out := make([]domain.ServiceRecord, len(s.services))
	copy(out, s.services)
	return out
}

func (s *serviceMockInspector) ListEndpoints() []domain.EndpointsRecord {
	if s.endpoints == nil {
		return nil
	}
	out := make([]domain.EndpointsRecord, len(s.endpoints))
	copy(out, s.endpoints)
	return out
}

func TestWebUIInspectorWithoutServiceSupportDegradesGracefully(t *testing.T) {
	// mockInspector 仅实现 ClusterInspector，未实现 ServiceInspector。
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read overview: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d, want 200", resp.StatusCode)
	}
	rawStr := string(raw)
	// 未实现 ServiceInspector 时 JSON 必须显式输出非 null 空数组 []，避免前端遍历异常。
	for _, want := range []string{`"services":[]`, `"endpoints":[]`} {
		if !strings.Contains(rawStr, want) {
			t.Fatalf("expected %s in degraded overview JSON, got: %s", want, rawStr)
		}
	}
	var payload webui.OverviewResponse
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal overview: %v", err)
	}
	if payload.Summary.ServicesTotal != 0 || payload.Summary.EndpointsReadyTotal != 0 ||
		payload.Services == nil || len(payload.Services) != 0 ||
		payload.Endpoints == nil || len(payload.Endpoints) != 0 {
		t.Fatalf("unexpected degraded overview payload: %+v", payload)
	}

	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mRaw, err := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", mResp.StatusCode)
	}
	mBody := string(mRaw)
	for _, want := range []string{
		"# HELP rail_services_total Total number of services.\n# TYPE rail_services_total gauge\nrail_services_total 0\n",
		"# HELP rail_service_endpoints_ready Number of ready backend endpoints per service.\n# TYPE rail_service_endpoints_ready gauge\n",
	} {
		if !strings.Contains(mBody, want) {
			t.Fatalf("degraded metrics missing %q\nfull output:\n%s", want, mBody)
		}
	}
}

func TestWebUIOverviewServicesEndpointsAndNamespaceFilter(t *testing.T) {
	// 编译期断言 ControlPlaneAdapter 实现可选 ServiceInspector 接口，且 nil 实例安全降级。
	var _ webui.ServiceInspector = (*webui.ControlPlaneAdapter)(nil)
	if got := webui.NewControlPlaneAdapter(nil).ListServices(); got != nil {
		t.Fatalf("nil adapter ListServices() = %v, want nil", got)
	}
	if got := webui.NewControlPlaneAdapter(nil).ListEndpoints(); got != nil {
		t.Fatalf("nil adapter ListEndpoints() = %v, want nil", got)
	}

	now := time.Date(2027, 1, 2, 16, 0, 0, 0, time.UTC)
	base := newMockInspector()
	nsMock := &namespaceMockInspector{
		mockInspector: base,
		namespaces: []domain.NamespaceRecord{
			{Name: "default", Version: 1, CreatedAt: now, UpdatedAt: now},
			{Name: "team-a", Version: 1, CreatedAt: now, UpdatedAt: now},
			{Name: "team-b", Version: 1, CreatedAt: now, UpdatedAt: now},
		},
	}
	// 故意按逆序注入 Service 与 Endpoints，验证输出按 ID / ServiceID 稳定排序。
	mock := &serviceMockInspector{
		namespaceMockInspector: nsMock,
		services: []domain.ServiceRecord{
			{
				ID:        "svc-legacy",
				Namespace: "",
				Name:      "legacy-api",
				ClusterIP: "10.96.0.20",
				Ports:     []domain.ServicePort{{Protocol: "tcp", Port: 80, TargetPort: 8080}},
				Selector:  map[string]string{"app": "legacy"},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:        "svc-b",
				Namespace: "team-b",
				Name:      "worker-b",
				ClusterIP: "10.96.0.12",
				Ports:     []domain.ServicePort{{Protocol: "tcp", Port: 9000, TargetPort: 9000}},
				Selector:  map[string]string{"app": "worker"},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:        "svc-a-headless",
				Namespace: "team-a",
				Name:      "db-headless",
				ClusterIP: domain.ClusterIPNone,
				Ports:     []domain.ServicePort{{Protocol: "tcp", Port: 5432, TargetPort: 5432}},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:        "svc-a-1",
				Namespace: "team-a",
				Name:      "web-a",
				ClusterIP: "10.96.0.10",
				Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
				Selector:  map[string]string{"app": "web"},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		endpoints: []domain.EndpointsRecord{
			{
				ServiceID: "svc-legacy",
				Namespace: "",
				Name:      "legacy-api",
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "ctr-l1", NodeID: "n1", PodIP: "10.244.0.9", TargetPort: 8080},
				},
			},
			{
				ServiceID: "svc-b",
				Namespace: "team-b",
				Name:      "worker-b",
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "ctr-b1", NodeID: "n1", PodIP: "10.244.0.5", TargetPort: 9000},
					{ContainerID: "ctr-b2", NodeID: "n2", PodIP: "10.244.0.6", TargetPort: 9000},
					{ContainerID: "ctr-b3", NodeID: "n2", PodIP: "10.244.0.7", TargetPort: 9000},
				},
			},
			{
				ServiceID: "svc-a-1",
				Namespace: "team-a",
				Name:      "web-a",
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "ctr-a1", NodeID: "n1", PodIP: "10.244.0.1", TargetPort: 8080},
					{ContainerID: "ctr-a2", NodeID: "n2", PodIP: "10.244.0.2", TargetPort: 8080},
				},
				NotReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "ctr-a3", NodeID: "n2", PodIP: "10.244.0.3", TargetPort: 8080},
				},
			},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	t.Run("unfiltered overview returns sorted services and endpoints", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview")
		if err != nil {
			t.Fatalf("GET /api/v1/overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode overview: %v", err)
		}
		if ov.Summary.ServicesTotal != 4 || ov.Summary.EndpointsReadyTotal != 6 {
			t.Fatalf("unexpected unfiltered service summary: %+v", ov.Summary)
		}
		if len(ov.Services) != 4 || ov.Services[0].ID != "svc-a-1" || ov.Services[1].ID != "svc-a-headless" ||
			ov.Services[2].ID != "svc-b" || ov.Services[3].ID != "svc-legacy" {
			t.Fatalf("services not sorted by ID: %+v", ov.Services)
		}
		if len(ov.Endpoints) != 3 || ov.Endpoints[0].ServiceID != "svc-a-1" ||
			ov.Endpoints[1].ServiceID != "svc-b" || ov.Endpoints[2].ServiceID != "svc-legacy" {
			t.Fatalf("endpoints not sorted by ServiceID: %+v", ov.Endpoints)
		}
	})

	t.Run("namespace=team-a filters services endpoints and summary", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=team-a")
		if err != nil {
			t.Fatalf("GET team-a overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode team-a overview: %v", err)
		}
		if ov.Summary.ServicesTotal != 2 || ov.Summary.EndpointsReadyTotal != 2 {
			t.Fatalf("unexpected team-a service summary: %+v", ov.Summary)
		}
		if len(ov.Services) != 2 || ov.Services[0].ID != "svc-a-1" || ov.Services[1].ID != "svc-a-headless" {
			t.Fatalf("unexpected team-a services: %+v", ov.Services)
		}
		if len(ov.Endpoints) != 1 || ov.Endpoints[0].ServiceID != "svc-a-1" || len(ov.Endpoints[0].NotReadyAddresses) != 1 {
			t.Fatalf("unexpected team-a endpoints: %+v", ov.Endpoints)
		}
	})

	t.Run("namespace=default normalizes empty namespace service and endpoints", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=default")
		if err != nil {
			t.Fatalf("GET default overview: %v", err)
		}
		defer resp.Body.Close()
		var ov webui.OverviewResponse
		if err := json.NewDecoder(resp.Body).Decode(&ov); err != nil {
			t.Fatalf("decode default overview: %v", err)
		}
		if ov.Summary.ServicesTotal != 1 || ov.Summary.EndpointsReadyTotal != 1 {
			t.Fatalf("unexpected default service summary: %+v", ov.Summary)
		}
		if len(ov.Services) != 1 || ov.Services[0].ID != "svc-legacy" ||
			len(ov.Endpoints) != 1 || ov.Endpoints[0].ServiceID != "svc-legacy" {
			t.Fatalf("unexpected default services/endpoints: services=%+v endpoints=%+v", ov.Services, ov.Endpoints)
		}
	})

	t.Run("unknown namespace returns empty non-null service arrays", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/api/v1/overview?namespace=missing-ns")
		if err != nil {
			t.Fatalf("GET missing-ns overview: %v", err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read missing-ns overview: %v", err)
		}
		rawStr := string(raw)
		for _, want := range []string{`"services":[]`, `"endpoints":[]`} {
			if !strings.Contains(rawStr, want) {
				t.Fatalf("expected %s in JSON, got %s", want, rawStr)
			}
		}
	})

	t.Run("controlplane adapter exposes real services and reconciled endpoints", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		srv, err := controlplane.New(controlplane.Config{
			ListenAddr:        lis.Addr().String(),
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: 100 * time.Millisecond,
			LeaseTTL:          5 * time.Second,
			ReconcileInterval: 50 * time.Millisecond,
		})
		if err != nil {
			_ = lis.Close()
			t.Fatalf("controlplane.New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		// 启动 ServeListener 以驱动单节点控制面对账循环，使 Heartbeat 后自动计算并落盘 Endpoints。
		go func() {
			done <- srv.ServeListener(ctx, lis)
		}()
		t.Cleanup(func() {
			cancel()
			srv.Stop()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
		})

		if _, err := srv.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: "team-a"}); err != nil {
			t.Fatalf("CreateNamespace: %v", err)
		}
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:         "node-svc-1",
			Address:        "127.0.0.1:29091",
			Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 40960},
			PortRangeStart: 30000,
			PortRangeEnd:   30099,
		}); err != nil {
			t.Fatalf("RegisterNode: %v", err)
		}
		cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			Namespace: "team-a",
			Name:      "web-pod",
			Spec: domain.ContainerSpec{
				Image:     "busybox:latest",
				Labels:    map[string]string{"app": "web"},
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 256},
			},
		})
		if err != nil {
			t.Fatalf("CreateContainer: %v", err)
		}
		svcResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
			Namespace: "team-a",
			Name:      "web-svc",
			Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
			Selector:  map[string]string{"app": "web"},
		})
		if err != nil {
			t.Fatalf("CreateService: %v", err)
		}
		if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
			NodeID: "node-svc-1",
			Containers: []apiv1.ContainerStatusReport{{
				ContainerID: cResp.Container.ID,
				Epoch:       cResp.Container.PlacementEpoch,
				ActualState: domain.ActualRunning,
				IPAddress:   "10.244.1.10",
				Ready:       true,
			}},
		}); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}

		adapterTS := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(srv)))
		defer adapterTS.Close()

		var ov webui.OverviewResponse
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			aResp, err := http.Get(adapterTS.URL + "/api/v1/overview?namespace=team-a")
			if err != nil {
				t.Fatalf("GET adapter overview: %v", err)
			}
			err = json.NewDecoder(aResp.Body).Decode(&ov)
			aResp.Body.Close()
			if err != nil {
				t.Fatalf("decode adapter overview: %v", err)
			}
			if ov.Summary.ServicesTotal == 1 && ov.Summary.EndpointsReadyTotal == 1 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if ov.Summary.ServicesTotal != 1 || ov.Summary.EndpointsReadyTotal != 1 ||
			len(ov.Services) != 1 || ov.Services[0].ID != svcResp.Service.ID ||
			len(ov.Endpoints) != 1 || ov.Endpoints[0].ServiceID != svcResp.Service.ID {
			t.Fatalf("unexpected real controlplane overview services/endpoints: %+v", ov)
		}

		mResp, err := http.Get(adapterTS.URL + "/metrics")
		if err != nil {
			t.Fatalf("GET adapter /metrics: %v", err)
		}
		mRaw, err := io.ReadAll(mResp.Body)
		mResp.Body.Close()
		if err != nil {
			t.Fatalf("read adapter /metrics: %v", err)
		}
		mBody := string(mRaw)
		wantMetric := fmt.Sprintf(`rail_service_endpoints_ready{service_id="%s",namespace="team-a",name="web-svc"} 1`, svcResp.Service.ID)
		if !strings.Contains(mBody, "rail_services_total 1\n") || !strings.Contains(mBody, wantMetric) {
			t.Fatalf("adapter /metrics missing expected service metrics (%q)\nfull:\n%s", wantMetric, mBody)
		}
	})
}

func TestWebUIMetricsServicesAndEndpointsEscaping(t *testing.T) {
	weirdID := "svc-\"a\n\\1"
	weirdNS := "ns-\"x\n\\y"
	weirdName := "web-\"q\n\\z"
	escapedID := `svc-\"a\n\\1`
	escapedNS := `ns-\"x\n\\y`
	escapedName := `web-\"q\n\\z`

	base := newMockInspector()
	mock := &serviceMockInspector{
		namespaceMockInspector: &namespaceMockInspector{mockInspector: base},
		services: []domain.ServiceRecord{
			{ID: "svc-z", Namespace: "", Name: "legacy"},
			{ID: "svc-headless", Namespace: "team-a", Name: "db", ClusterIP: domain.ClusterIPNone},
			{ID: weirdID, Namespace: weirdNS, Name: weirdName},
		},
		endpoints: []domain.EndpointsRecord{
			{
				ServiceID: weirdID,
				Namespace: weirdNS,
				Name:      weirdName,
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "c1", PodIP: "10.244.1.1"},
					{ContainerID: "c2", PodIP: "10.244.1.2"},
				},
			},
			{
				ServiceID: "svc-z",
				Namespace: "",
				Name:      "legacy",
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "c3", PodIP: "10.244.1.3"},
				},
			},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", resp.StatusCode)
	}
	body := string(raw)

	lineWeird := fmt.Sprintf(`rail_service_endpoints_ready{service_id="%s",namespace="%s",name="%s"} 2`, escapedID, escapedNS, escapedName)
	lineHeadless := `rail_service_endpoints_ready{service_id="svc-headless",namespace="team-a",name="db"} 0`
	lineLegacy := `rail_service_endpoints_ready{service_id="svc-z",namespace="default",name="legacy"} 1`

	for _, want := range []string{
		"# HELP rail_services_total Total number of services.\n# TYPE rail_services_total gauge\nrail_services_total 3\n",
		"# HELP rail_service_endpoints_ready Number of ready backend endpoints per service.\n# TYPE rail_service_endpoints_ready gauge\n",
		lineWeird,
		lineHeadless,
		lineLegacy,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q\nfull output:\n%s", want, body)
		}
	}

	// 按 Service.ID 字节序升序输出：svc-"... ('"'=34) < svc-headless ('h'=104) < svc-z ('z'=122)。
	idxWeird := strings.Index(body, lineWeird)
	idxHeadless := strings.Index(body, lineHeadless)
	idxLegacy := strings.Index(body, lineLegacy)
	if !(idxWeird >= 0 && idxWeird < idxHeadless && idxHeadless < idxLegacy) {
		t.Fatalf("service endpoint metrics not sorted by service ID: weird=%d headless=%d legacy=%d", idxWeird, idxHeadless, idxLegacy)
	}
}

func TestWebUIIndexHTMLContainsReadOnlyServicesSection(t *testing.T) {
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	html := string(raw)

	for _, want := range []string{
		"grid-template-columns: repeat(4, minmax(0, 1fr));",
		`id="kpi-services"`,
		`id="kpi-services-sub"`,
		`id="services-panel"`,
		`id="services-count"`,
		`id="services-tbody"`,
		"<th>ClusterIP</th>",
		"<th>Ports</th>",
		"<th>Endpoints (Ready / NotReady)</th>",
		"<th>Selector</th>",
		"renderServices",
		"renderNamespaceOptions(namespaces, containers, deployments, services)",
		`<option value="Deployment">Deployment</option>`,
		`<option value="Service">Service</option>`,
		`makeEmptyRow(7,`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("dashboard HTML missing services marker %q", want)
		}
	}

	for _, forbidden := range []string{
		"grid-template-columns: repeat(8, minmax(0, 1fr));",
		"@media (max-width: 1120px)",
	} {
		if strings.Contains(html, forbidden) {
			t.Fatalf("dashboard HTML still contains obsolete KPI layout rule %q", forbidden)
		}
	}

	// 验证 Services 面板位于 Deployments 面板与容器面板之间。
	depIdx := strings.Index(html, `id="deployments-panel"`)
	svcIdx := strings.Index(html, `id="services-panel"`)
	ctrIdx := strings.Index(html, `id="containers-tbody"`)
	if !(depIdx >= 0 && depIdx < svcIdx && svcIdx < ctrIdx) {
		t.Fatalf("expected services-panel between deployments-panel and containers table (dep=%d svc=%d ctr=%d)", depIdx, svcIdx, ctrIdx)
	}

	// Services 面板本身必须严格只读，不包含任何表单或交互写控件。
	panelEnd := strings.Index(html[svcIdx:], "</section>")
	if panelEnd <= 0 {
		t.Fatalf("failed to locate services-panel closing tag")
	}
	panelHTML := strings.ToLower(html[svcIdx : svcIdx+panelEnd])
	for _, forbidden := range []string{"<form", "<button", "<input", "<select", "<textarea"} {
		if strings.Contains(panelHTML, forbidden) {
			t.Fatalf("services panel must be strictly read-only, found %q", forbidden)
		}
	}

	lowerHTML := strings.ToLower(html)
	for _, forbidden := range []string{
		"innerhtml",
		"outerhtml",
		"document.write",
		`method: "post"`,
		`method: 'post'`,
		`method: "put"`,
		`method: 'put'`,
		`method: "delete"`,
		`method: 'delete'`,
		`method: "patch"`,
		`method: 'patch'`,
		"/api/v1/services",
		"createservice",
		"deleteservice",
		"updateservice",
	} {
		if strings.Contains(lowerHTML, forbidden) {
			t.Fatalf("dashboard HTML contains forbidden marker %q", forbidden)
		}
	}
}

type workloadMockInspector struct {
	*serviceMockInspector
	hpas         []domain.HPARecord
	daemonSets   []domain.DaemonSetRecord
	jobs         []domain.JobRecord
	cronJobs     []domain.CronJobRecord
	statefulSets []domain.StatefulSetRecord
}

func (w *workloadMockInspector) ListHPAs() []domain.HPARecord {
	if w.hpas == nil {
		return nil
	}
	out := make([]domain.HPARecord, len(w.hpas))
	copy(out, w.hpas)
	return out
}

func (w *workloadMockInspector) ListDaemonSets() []domain.DaemonSetRecord {
	if w.daemonSets == nil {
		return nil
	}
	out := make([]domain.DaemonSetRecord, len(w.daemonSets))
	copy(out, w.daemonSets)
	return out
}

func (w *workloadMockInspector) ListJobs() []domain.JobRecord {
	if w.jobs == nil {
		return nil
	}
	out := make([]domain.JobRecord, len(w.jobs))
	copy(out, w.jobs)
	return out
}

func (w *workloadMockInspector) ListCronJobs() []domain.CronJobRecord {
	if w.cronJobs == nil {
		return nil
	}
	out := make([]domain.CronJobRecord, len(w.cronJobs))
	copy(out, w.cronJobs)
	return out
}

func (w *workloadMockInspector) ListStatefulSets() []domain.StatefulSetRecord {
	if w.statefulSets == nil {
		return nil
	}
	out := make([]domain.StatefulSetRecord, len(w.statefulSets))
	copy(out, w.statefulSets)
	return out
}

func TestWebUIInspectorWithoutWorkloadSupportDegradesGracefully(t *testing.T) {
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	// 未实现 5 个可选 Workload Inspector 时，overview JSON 必须输出非 nil 空数组 [] 与零值汇总。
	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read overview: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body := string(raw)
	for _, want := range []string{
		`"hpas":[]`,
		`"daemon_sets":[]`,
		`"jobs":[]`,
		`"cron_jobs":[]`,
		`"stateful_sets":[]`,
		`"hpas_total":0`,
		`"daemon_sets_total":0`,
		`"jobs_total":0`,
		`"jobs_active_total":0`,
		`"cron_jobs_total":0`,
		`"cron_jobs_active_total":0`,
		`"stateful_sets_total":0`,
		`"stateful_sets_ready_replicas":0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("overview JSON missing %q: %s", want, body)
		}
	}

	// Prometheus /metrics 仍应输出完整指标头与 0 值总数，保证告警表达式稳定求值。
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mRaw, err := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", mResp.StatusCode)
	}
	metrics := string(mRaw)
	for _, want := range []string{
		"rail_hpas_total 0",
		"rail_daemonsets_total 0",
		"rail_jobs_total 0",
		"rail_jobs_active_total 0",
		"rail_cronjobs_total 0",
		"rail_cronjobs_active_total 0",
		"rail_statefulsets_total 0",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing zero gauge %q\nfull:\n%s", want, metrics)
		}
	}
}

func TestWebUIOverviewWorkloadsAndNamespaceFilter(t *testing.T) {
	now := time.Date(2027, 1, 3, 10, 0, 0, 0, time.UTC)
	insp := &workloadMockInspector{
		serviceMockInspector: &serviceMockInspector{
			namespaceMockInspector: &namespaceMockInspector{
				mockInspector: newMockInspector(),
				namespaces: []domain.NamespaceRecord{
					{Name: "default"},
					{Name: "team-a"},
					{Name: "empty-ns"},
				},
			},
		},
		hpas: []domain.HPARecord{
			{ID: "hpa-2", Namespace: "team-a", Name: "api-hpa", TargetDeployment: "api", MinReplicas: 1, MaxReplicas: 5, CurrentReplicas: 2, DesiredReplicas: 3},
			{ID: "hpa-1", Namespace: "", Name: "def-hpa", TargetDeployment: "web", MinReplicas: 1, MaxReplicas: 3, CurrentReplicas: 1, DesiredReplicas: 1},
		},
		daemonSets: []domain.DaemonSetRecord{
			{ID: "ds-1", Namespace: "default", Name: "log-agent", DesiredNumberScheduled: 2, CurrentNumberScheduled: 2, NumberReady: 2},
			{ID: "ds-2", Namespace: "team-a", Name: "metrics-agent", DesiredNumberScheduled: 1, CurrentNumberScheduled: 1, NumberReady: 0},
		},
		jobs: []domain.JobRecord{
			{ID: "job-1", Namespace: "", Name: "migrate", Completions: 1, Parallelism: 1, Succeeded: 1, Completed: true, CompletionReason: "Complete"},
			{ID: "job-2", Namespace: "team-a", Name: "batch-a", Completions: 2, Parallelism: 1, Active: 1, Completed: false},
			{ID: "job-3", Namespace: "team-a", Name: "deleting-job", Completed: false, Deleting: true},
		},
		cronJobs: []domain.CronJobRecord{
			{ID: "cj-1", Namespace: "default", Name: "nightly", Schedule: "0 2 * * *", ConcurrencyPolicy: domain.ConcurrencyForbid, Suspend: false, ActiveJobIDs: []string{"job-x"}},
			{ID: "cj-2", Namespace: "team-a", Name: "paused-cj", Schedule: "*/5 * * * *", ConcurrencyPolicy: domain.ConcurrencyAllow, Suspend: true, LastScheduleTime: &now},
		},
		statefulSets: []domain.StatefulSetRecord{
			{ID: "sts-1", Namespace: "", Name: "db", ServiceName: "db-headless", Replicas: 2, CurrentReplicas: 2, ReadyReplicas: 2, PodManagementPolicy: domain.OrderedReady},
			{ID: "sts-2", Namespace: "team-a", Name: "cache", ServiceName: "cache-headless", Replicas: 3, CurrentReplicas: 2, ReadyReplicas: 1, PodManagementPolicy: domain.Parallel},
			// Deleting 状态副本不应计入 StatefulSetsReadyReplicas，防止删除中实例虚高就绪统计。
			{ID: "sts-3", Namespace: "team-a", Name: "old-db", ServiceName: "db-headless", Replicas: 5, CurrentReplicas: 5, ReadyReplicas: 5, Deleting: true, PodManagementPolicy: domain.OrderedReady},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(insp))
	defer ts.Close()

	// 1. 全量概览聚合统计与排序。
	resp, err := http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	var all struct {
		Summary struct {
			HPAsTotal                 int `json:"hpas_total"`
			DaemonSetsTotal           int `json:"daemon_sets_total"`
			JobsTotal                 int `json:"jobs_total"`
			JobsActiveTotal           int `json:"jobs_active_total"`
			CronJobsTotal             int `json:"cron_jobs_total"`
			CronJobsActiveTotal       int `json:"cron_jobs_active_total"`
			StatefulSetsTotal         int `json:"stateful_sets_total"`
			StatefulSetsReadyReplicas int `json:"stateful_sets_ready_replicas"`
		} `json:"summary"`
		HPAs         []domain.HPARecord         `json:"hpas"`
		DaemonSets   []domain.DaemonSetRecord   `json:"daemon_sets"`
		Jobs         []domain.JobRecord         `json:"jobs"`
		CronJobs     []domain.CronJobRecord     `json:"cron_jobs"`
		StatefulSets []domain.StatefulSetRecord `json:"stateful_sets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&all); err != nil {
		resp.Body.Close()
		t.Fatalf("decode overview: %v", err)
	}
	resp.Body.Close()
	if all.Summary.HPAsTotal != 2 || all.Summary.DaemonSetsTotal != 2 ||
		all.Summary.JobsTotal != 3 || all.Summary.JobsActiveTotal != 1 ||
		all.Summary.CronJobsTotal != 2 || all.Summary.CronJobsActiveTotal != 1 ||
		all.Summary.StatefulSetsTotal != 3 || all.Summary.StatefulSetsReadyReplicas != 3 {
		t.Fatalf("unexpected workload summary: %+v", all.Summary)
	}
	if all.HPAs[0].ID != "hpa-1" || all.HPAs[1].ID != "hpa-2" {
		t.Fatalf("expected HPAs sorted by ID, got %+v", all.HPAs)
	}

	// 2. ?namespace=default 应归一化空 namespace 记录。
	defResp, err := http.Get(ts.URL + "/api/v1/overview?namespace=default")
	if err != nil {
		t.Fatalf("GET overview?namespace=default: %v", err)
	}
	var def struct {
		Summary struct {
			HPAsTotal                 int `json:"hpas_total"`
			JobsTotal                 int `json:"jobs_total"`
			JobsActiveTotal           int `json:"jobs_active_total"`
			CronJobsActiveTotal       int `json:"cron_jobs_active_total"`
			StatefulSetsReadyReplicas int `json:"stateful_sets_ready_replicas"`
		} `json:"summary"`
		HPAs         []domain.HPARecord         `json:"hpas"`
		DaemonSets   []domain.DaemonSetRecord   `json:"daemon_sets"`
		Jobs         []domain.JobRecord         `json:"jobs"`
		CronJobs     []domain.CronJobRecord     `json:"cron_jobs"`
		StatefulSets []domain.StatefulSetRecord `json:"stateful_sets"`
	}
	if err := json.NewDecoder(defResp.Body).Decode(&def); err != nil {
		defResp.Body.Close()
		t.Fatalf("decode default overview: %v", err)
	}
	defResp.Body.Close()
	if def.Summary.HPAsTotal != 1 || len(def.HPAs) != 1 || def.HPAs[0].ID != "hpa-1" ||
		def.Summary.JobsTotal != 1 || def.Summary.JobsActiveTotal != 0 ||
		def.Summary.CronJobsActiveTotal != 1 || def.Summary.StatefulSetsReadyReplicas != 2 {
		t.Fatalf("unexpected default namespace workload view: %+v", def)
	}

	// 3. ?namespace=empty-ns 必须返回非 nil 空数组 []。
	emptyResp, err := http.Get(ts.URL + "/api/v1/overview?namespace=empty-ns")
	if err != nil {
		t.Fatalf("GET overview?namespace=empty-ns: %v", err)
	}
	emptyRaw, err := io.ReadAll(emptyResp.Body)
	emptyResp.Body.Close()
	if err != nil {
		t.Fatalf("read empty-ns overview: %v", err)
	}
	for _, want := range []string{
		`"hpas":[]`,
		`"daemon_sets":[]`,
		`"jobs":[]`,
		`"cron_jobs":[]`,
		`"stateful_sets":[]`,
	} {
		if !strings.Contains(string(emptyRaw), want) {
			t.Fatalf("empty-ns overview missing %q: %s", want, string(emptyRaw))
		}
	}
}

func TestWebUIMetricsWorkloadsEscaping(t *testing.T) {
	weirdName := "w-\"q\nl\\e"
	escaped := `w-\"q\nl\\e`
	insp := &workloadMockInspector{
		serviceMockInspector: &serviceMockInspector{
			namespaceMockInspector: &namespaceMockInspector{
				mockInspector: newMockInspector(),
			},
		},
		hpas: []domain.HPARecord{
			{ID: "hpa-1", Namespace: "team-a", Name: weirdName, CurrentReplicas: 2, DesiredReplicas: 4},
		},
		daemonSets: []domain.DaemonSetRecord{
			{ID: "ds-1", Namespace: "team-a", Name: weirdName, DesiredNumberScheduled: 3, NumberReady: 2},
		},
		jobs: []domain.JobRecord{
			{ID: "job-1", Namespace: "", Name: weirdName, Succeeded: 1, Failed: 2, Active: 1, Completed: false},
		},
		cronJobs: []domain.CronJobRecord{
			{ID: "cj-1", Namespace: "team-a", Name: weirdName, Suspend: false, ActiveJobIDs: []string{"j1", "j2"}},
		},
		statefulSets: []domain.StatefulSetRecord{
			{ID: "sts-1", Namespace: "team-a", Name: weirdName, Replicas: 3, ReadyReplicas: 2},
		},
	}

	ts := httptest.NewServer(webui.NewHandler(insp))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	body := string(raw)
	for _, want := range []string{
		"rail_hpas_total 1",
		fmt.Sprintf(`rail_hpa_replicas_current{hpa_id="hpa-1",namespace="team-a",name="%s"} 2`, escaped),
		fmt.Sprintf(`rail_hpa_replicas_desired{hpa_id="hpa-1",namespace="team-a",name="%s"} 4`, escaped),
		"rail_daemonsets_total 1",
		fmt.Sprintf(`rail_daemonset_desired_scheduled{daemonset_id="ds-1",namespace="team-a",name="%s"} 3`, escaped),
		fmt.Sprintf(`rail_daemonset_number_ready{daemonset_id="ds-1",namespace="team-a",name="%s"} 2`, escaped),
		"rail_jobs_total 1",
		"rail_jobs_active_total 1",
		fmt.Sprintf(`rail_job_succeeded{job_id="job-1",namespace="default",name="%s"} 1`, escaped),
		fmt.Sprintf(`rail_job_failed{job_id="job-1",namespace="default",name="%s"} 2`, escaped),
		fmt.Sprintf(`rail_job_active{job_id="job-1",namespace="default",name="%s"} 1`, escaped),
		"rail_cronjobs_total 1",
		"rail_cronjobs_active_total 1",
		fmt.Sprintf(`rail_cronjob_active_jobs{cronjob_id="cj-1",namespace="team-a",name="%s"} 2`, escaped),
		"rail_statefulsets_total 1",
		fmt.Sprintf(`rail_statefulset_replicas_desired{statefulset_id="sts-1",namespace="team-a",name="%s"} 3`, escaped),
		fmt.Sprintf(`rail_statefulset_replicas_ready{statefulset_id="sts-1",namespace="team-a",name="%s"} 2`, escaped),
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q\nfull:\n%s", want, body)
		}
	}
}

func TestWebUIIndexHTMLContainsReadOnlyWorkloadsPanel(t *testing.T) {
	mock := newMockInspector()
	ts := httptest.NewServer(webui.NewHandler(mock))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /: %v", err)
	}
	html := string(raw)

	for _, want := range []string{
		"grid-template-columns: repeat(4, minmax(0, 1fr));",
		`id="kpi-hpas"`,
		`id="kpi-daemonsets"`,
		`id="kpi-jobs"`,
		`id="kpi-statefulsets"`,
		`id="workloads-panel"`,
		`id="workloads-thead"`,
		`id="workloads-tbody"`,
		`role="tablist"`,
		`data-workload-tab="hpas"`,
		`data-workload-tab="daemonsets"`,
		`data-workload-tab="jobs"`,
		`data-workload-tab="cronjobs"`,
		`data-workload-tab="statefulsets"`,
		`aria-selected="true"`,
		`<option value="HPA">HPA</option>`,
		`<option value="DaemonSet">DaemonSet</option>`,
		`<option value="Job">Job</option>`,
		`<option value="CronJob">CronJob</option>`,
		`<option value="StatefulSet">StatefulSet</option>`,
		"renderWorkloads",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("dashboard HTML missing workloads marker %q", want)
		}
	}

	// 验证 DOM 顺序：#deployments-panel < #services-panel < #workloads-panel < #containers-tbody。
	depIdx := strings.Index(html, `id="deployments-panel"`)
	svcIdx := strings.Index(html, `id="services-panel"`)
	wlIdx := strings.Index(html, `id="workloads-panel"`)
	ctrIdx := strings.Index(html, `id="containers-tbody"`)
	if !(depIdx >= 0 && depIdx < svcIdx && svcIdx < wlIdx && wlIdx < ctrIdx) {
		t.Fatalf("expected #deployments-panel < #services-panel < #workloads-panel < #containers-tbody (dep=%d svc=%d wl=%d ctr=%d)",
			depIdx, svcIdx, wlIdx, ctrIdx)
	}

	// 验证 #workloads-panel 严格只读：仅允许 5 个 Tab 切换 button，禁止任何表单/输入控件或内联 onclick。
	panelEnd := strings.Index(html[wlIdx:], "</section>")
	if panelEnd <= 0 {
		t.Fatalf("failed to locate workloads-panel closing tag")
	}
	panelHTML := strings.ToLower(html[wlIdx : wlIdx+panelEnd])
	if got := strings.Count(panelHTML, "<button"); got != 5 {
		t.Fatalf("expected exactly 5 tab buttons in workloads-panel, got %d", got)
	}
	for _, forbidden := range []string{"<form", "<input", "<select", "<textarea", "onclick="} {
		if strings.Contains(panelHTML, forbidden) {
			t.Fatalf("workloads panel must be strictly read-only, found %q", forbidden)
		}
	}

	lowerHTML := strings.ToLower(html)
	for _, forbidden := range []string{
		"/api/v1/hpas",
		"/api/v1/daemonsets",
		"/api/v1/jobs",
		"/api/v1/cronjobs",
		"/api/v1/statefulsets",
		"onclick=",
	} {
		if strings.Contains(lowerHTML, forbidden) {
			t.Fatalf("dashboard HTML contains forbidden marker %q", forbidden)
		}
	}
}

func TestControlPlaneAdapterWorkloadsLeaderAndFollower(t *testing.T) {
	ctx := context.Background()
	ids := []string{"m1", "m2", "m3"}
	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
	}

	type node struct {
		id     string
		srv    *controlplane.Server
		cancel context.CancelFunc
		done   chan error
	}
	nodes := make([]*node, len(ids))
	t.Cleanup(func() {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			n.cancel()
			n.srv.Stop()
			select {
			case <-n.done:
			case <-time.After(5 * time.Second):
			}
		}
	})

	for i, id := range ids {
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            listeners[i].Addr().String(),
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategySpread,
			HeartbeatInterval:     100 * time.Millisecond,
			LeaseTTL:              5 * time.Second,
			ReconcileInterval:     100 * time.Millisecond,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   600 * time.Millisecond,
			RaftHeartbeatInterval: 100 * time.Millisecond,
		})
		if err != nil {
			for j := i; j < len(listeners); j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("controlplane.New(%s): %v", id, err)
		}
		nCtx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(nCtx, l)
		}(srv, listeners[i])
		nodes[i] = &node{id: id, srv: srv, cancel: cancel, done: done}
	}

	var leader, follower *node
	electDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(electDeadline) {
		var candLeader, candFollower *node
		for _, n := range nodes {
			st := n.srv.RaftStatus()
			if st.Role == raft.RoleLeader {
				candLeader = n
			} else if st.LeaderID != "" && st.LeaderAddr != "" {
				candFollower = n
			}
		}
		if candLeader != nil && candFollower != nil && candLeader.id == candFollower.srv.RaftStatus().LeaderID {
			if _, err := candLeader.srv.ListNodes(ctx, &apiv1.ListNodesReq{}); err == nil {
				leader, follower = candLeader, candFollower
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if leader == nil || follower == nil {
		t.Fatalf("cluster did not elect activated leader + follower in time")
	}

	if _, err := leader.srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "default",
		Name:      "web",
		Replicas:  1,
		Template: domain.ContainerSpec{
			Image:     "web:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	}); err != nil {
		t.Fatalf("CreateDeployment: %v", err)
	}
	hpaResp, err := leader.srv.CreateHPA(ctx, &apiv1.CreateHPAReq{
		Namespace:        "default",
		Name:             "web-hpa",
		TargetDeployment: "web",
		MinReplicas:      1,
		MaxReplicas:      3,
		TargetCPUPercent: 60,
	})
	if err != nil {
		t.Fatalf("CreateHPA: %v", err)
	}
	dsResp, err := leader.srv.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		Namespace: "default",
		Name:      "agent-ds",
		Template: domain.ContainerSpec{
			Image:     "ds:v1",
			Resources: domain.ResourceSpec{CPUMillis: 50, MemoryMB: 32, DiskMB: 32},
		},
	})
	if err != nil {
		t.Fatalf("CreateDaemonSet: %v", err)
	}
	jobResp, err := leader.srv.CreateJob(ctx, &apiv1.CreateJobReq{
		Namespace: "default",
		Name:      "init-job",
		Template: domain.ContainerSpec{
			Image:         "job:v1",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 50, MemoryMB: 32, DiskMB: 32},
		},
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	cjResp, err := leader.srv.CreateCronJob(ctx, &apiv1.CreateCronJobReq{
		Namespace: "default",
		Name:      "nightly-cj",
		Schedule:  "0 2 * * *",
		JobTemplate: domain.JobSpec{
			Completions: 1,
			Parallelism: 1,
			Template: domain.ContainerSpec{
				Image:         "cj:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 50, MemoryMB: 32, DiskMB: 32},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCronJob: %v", err)
	}
	stsResp, err := leader.srv.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		Namespace: "default",
		Name:      "db-sts",
		Replicas:  1,
		Template: domain.ContainerSpec{
			Image:     "db:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}

	leaderAdapter := webui.NewControlPlaneAdapter(leader.srv)
	followerAdapter := webui.NewControlPlaneAdapter(follower.srv)
	var (
		_ webui.HPAInspector         = followerAdapter
		_ webui.DaemonSetInspector   = followerAdapter
		_ webui.JobInspector         = followerAdapter
		_ webui.CronJobInspector     = followerAdapter
		_ webui.StatefulSetInspector = followerAdapter
	)

	// 等待 Follower 本地状态机复制完全部 5 类工作负载记录后，通过 Follower ControlPlaneAdapter 断言与 Leader 一致。
	replDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(replDeadline) {
		if len(followerAdapter.ListHPAs()) == 1 &&
			len(followerAdapter.ListDaemonSets()) == 1 &&
			len(followerAdapter.ListJobs()) == 1 &&
			len(followerAdapter.ListCronJobs()) == 1 &&
			len(followerAdapter.ListStatefulSets()) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	if follower.srv.RaftStatus().Role == raft.RoleLeader {
		t.Fatalf("expected follower node %s to remain non-leader during read check", follower.id)
	}
	if len(leaderAdapter.ListHPAs()) != 1 || len(followerAdapter.ListHPAs()) != 1 ||
		followerAdapter.ListHPAs()[0].ID != hpaResp.HPA.ID ||
		len(leaderAdapter.ListDaemonSets()) != 1 || len(followerAdapter.ListDaemonSets()) != 1 ||
		followerAdapter.ListDaemonSets()[0].ID != dsResp.DaemonSet.ID ||
		len(leaderAdapter.ListJobs()) != 1 || len(followerAdapter.ListJobs()) != 1 ||
		followerAdapter.ListJobs()[0].ID != jobResp.Job.ID ||
		len(leaderAdapter.ListCronJobs()) != 1 || len(followerAdapter.ListCronJobs()) != 1 ||
		followerAdapter.ListCronJobs()[0].ID != cjResp.CronJob.ID ||
		len(leaderAdapter.ListStatefulSets()) != 1 || len(followerAdapter.ListStatefulSets()) != 1 ||
		followerAdapter.ListStatefulSets()[0].ID != stsResp.StatefulSet.ID {
		t.Fatalf("follower workload snapshots did not match leader: hpa=%v ds=%v job=%v cj=%v sts=%v",
			followerAdapter.ListHPAs(), followerAdapter.ListDaemonSets(), followerAdapter.ListJobs(),
			followerAdapter.ListCronJobs(), followerAdapter.ListStatefulSets())
	}
}
