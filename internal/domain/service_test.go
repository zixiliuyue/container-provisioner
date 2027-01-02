package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func computeTestSpecHash(t *testing.T, spec ContainerSpec) string {
	t.Helper()
	data, err := json.Marshal(spec.Normalized())
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestServiceContainerRecordIPAddressAndSpecHashInvariant(t *testing.T) {
	spec := ContainerSpec{
		Image:         "nginx:1.25",
		Resources:     ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 1024},
		RestartPolicy: RestartOnFailure,
		Ports: []PortMapping{
			{ContainerPort: 80, HostPort: 0, Protocol: "tcp"},
		},
		Labels: map[string]string{"app": "web"},
	}

	recWithoutIP := ContainerRecord{
		ID:        "ctr-1",
		Namespace: "default",
		Name:      "web-1",
		Spec:      spec,
	}
	rawWithoutIP, err := json.Marshal(recWithoutIP)
	if err != nil {
		t.Fatalf("marshal recWithoutIP: %v", err)
	}
	if strings.Contains(string(rawWithoutIP), "ip_address") {
		t.Fatalf("expected ip_address omitempty when empty, got JSON: %s", string(rawWithoutIP))
	}

	recWithIP := recWithoutIP
	recWithIP.IPAddress = "10.244.1.15"
	rawWithIP, err := json.Marshal(recWithIP)
	if err != nil {
		t.Fatalf("marshal recWithIP: %v", err)
	}
	if !strings.Contains(string(rawWithIP), `"ip_address":"10.244.1.15"`) {
		t.Fatalf("expected ip_address in JSON, got: %s", string(rawWithIP))
	}

	var decoded ContainerRecord
	if err := json.Unmarshal(rawWithIP, &decoded); err != nil {
		t.Fatalf("unmarshal recWithIP: %v", err)
	}
	if decoded.IPAddress != "10.244.1.15" {
		t.Fatalf("decoded IPAddress = %q, want %q", decoded.IPAddress, "10.244.1.15")
	}

	// ContainerRecord.IPAddress 绝不能影响 ContainerSpec 及其 SpecHash，保证 Phase 1-8 幂等与滚动升级哈希不变性。
	h1 := computeTestSpecHash(t, recWithoutIP.Spec)
	h2 := computeTestSpecHash(t, recWithIP.Spec)
	if h1 != h2 {
		t.Fatalf("SpecHash changed when ContainerRecord.IPAddress set: %s vs %s", h1, h2)
	}
}

func TestServiceRBACResources(t *testing.T) {
	rule := PolicyRule{
		Resources: []string{ResourceServices, ResourceEndpoints},
		Verbs:     []string{VerbGet, VerbList, VerbCreate, VerbUpdate, VerbDelete},
	}
	if err := ValidatePolicyRule(rule); err != nil {
		t.Fatalf("expected services/endpoints policy rule valid, got: %v", err)
	}

	role := RoleRecord{
		ID:        "role-svc",
		Namespace: "team-a",
		Name:      "svc-editor",
		Rules:     []PolicyRule{rule},
	}
	binding := RoleBindingRecord{
		ID:        "rb-svc",
		Namespace: "team-a",
		Name:      "alice-svc-editor",
		RoleRef:   "svc-editor",
		Subjects:  []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}
	alice := Principal{Name: "alice"}

	for _, res := range []string{ResourceServices, ResourceEndpoints} {
		allowed, reason := Authorize(alice, []RoleRecord{role}, []RoleBindingRecord{binding}, VerbGet, res, "team-a", "api")
		if !allowed {
			t.Fatalf("expected alice allowed get %s in team-a, denied: %s", res, reason)
		}
		allowedOther, _ := Authorize(alice, []RoleRecord{role}, []RoleBindingRecord{binding}, VerbGet, res, "team-b", "api")
		if allowedOther {
			t.Fatalf("expected alice denied get %s in team-b", res)
		}
	}
}

func TestServiceNormalizeAndValidate(t *testing.T) {
	t.Run("valid auto static and headless services", func(t *testing.T) {
		validCases := []struct {
			name string
			svc  ServiceRecord
		}{
			{
				name: "auto cluster ip",
				svc: ServiceRecord{
					Name: "web",
					Ports: []ServicePort{
						{Name: "http", Port: 80},
					},
					Selector: map[string]string{"app": "web"},
				},
			},
			{
				name: "static cluster ip with clientip affinity and udp",
				svc: ServiceRecord{
					Namespace:       "team-a",
					Name:            "dns-udp",
					ClusterIP:       "10.96.0.10",
					SessionAffinity: SessionAffinityClientIP,
					Ports: []ServicePort{
						{Name: "dns-udp", Protocol: " UDP ", Port: 53, TargetPort: 5353},
						{Name: "dns-tcp", Protocol: "TCP", Port: 53, TargetPort: 5353},
					},
					Selector: map[string]string{"app": "coredns"},
				},
			},
			{
				name: "headless selectorless service",
				svc: ServiceRecord{
					Namespace:       "prod",
					Name:            "external-db",
					ClusterIP:       ClusterIPNone,
					SessionAffinity: SessionAffinityNone,
					Ports: []ServicePort{
						{Port: 5432, TargetPort: 5432},
						{Port: 5433, TargetPort: 5433, Protocol: "udp"},
					},
				},
			},
		}

		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				if err := ValidateServiceRecord(tc.svc); err != nil {
					t.Fatalf("expected valid service %s, got err: %v", tc.name, err)
				}
			})
		}
	})

	t.Run("normalization defaults and deep copy", func(t *testing.T) {
		raw := ServiceRecord{
			ID:        "  svc-1  ",
			Namespace: "   ",
			Name:      "  api-svc  ",
			ClusterIP: "  10.96.1.2  ",
			Ports: []ServicePort{
				{Name: "  http  ", Protocol: " TCP ", Port: 80, TargetPort: 0},
				{Protocol: "", Port: 8443, TargetPort: 9443},
			},
			Selector: map[string]string{"app": "api"},
		}
		norm := NormalizeServiceRecord(raw)
		if norm.ID != "svc-1" {
			t.Fatalf("norm.ID = %q, want %q", norm.ID, "svc-1")
		}
		if norm.Namespace != DefaultNamespace {
			t.Fatalf("norm.Namespace = %q, want %q", norm.Namespace, DefaultNamespace)
		}
		if norm.Name != "api-svc" {
			t.Fatalf("norm.Name = %q, want %q", norm.Name, "api-svc")
		}
		if norm.ClusterIP != "10.96.1.2" {
			t.Fatalf("norm.ClusterIP = %q, want %q", norm.ClusterIP, "10.96.1.2")
		}
		if norm.SessionAffinity != SessionAffinityNone {
			t.Fatalf("norm.SessionAffinity = %q, want %q", norm.SessionAffinity, SessionAffinityNone)
		}
		if norm.Ports[0].Name != "http" || norm.Ports[0].Protocol != "tcp" || norm.Ports[0].TargetPort != 80 {
			t.Fatalf("unexpected norm.Ports[0]: %+v", norm.Ports[0])
		}
		if norm.Ports[1].Protocol != "tcp" || norm.Ports[1].TargetPort != 9443 {
			t.Fatalf("unexpected norm.Ports[1]: %+v", norm.Ports[1])
		}

		// 验证修改归一化结果不会反污染输入对象。
		norm.Ports[0].Port = 999
		norm.Selector["app"] = "mutated"
		if raw.Ports[0].Port != 80 || raw.Selector["app"] != "api" {
			t.Fatalf("NormalizeServiceRecord aliased caller slices/maps")
		}
	})

	t.Run("invalid service cases rejected", func(t *testing.T) {
		base := func() ServiceRecord {
			return ServiceRecord{
				Namespace: "default",
				Name:      "web",
				Ports:     []ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
				Selector:  map[string]string{"app": "web"},
			}
		}

		mutate := func(fn func(*ServiceRecord)) ServiceRecord {
			s := base()
			fn(&s)
			return s
		}

		invalidCases := []struct {
			name string
			svc  ServiceRecord
		}{
			{"empty name", mutate(func(s *ServiceRecord) { s.Name = "" })},
			{"whitespace padded name", mutate(func(s *ServiceRecord) { s.Name = " web " })},
			{"uppercase name", mutate(func(s *ServiceRecord) { s.Name = "Web" })},
			{"invalid namespace", mutate(func(s *ServiceRecord) { s.Namespace = "team/a" })},
			{"invalid cluster_ip text", mutate(func(s *ServiceRecord) { s.ClusterIP = "not-an-ip" })},
			{"lowercase none cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "none" })},
			{"whitespace cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = " 10.96.0.10 " })},
			{"ipv6 cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "fd00::1" })},
			{"ipv4-mapped ipv6 cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "::ffff:10.96.0.10" })},
			{"unspecified cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "0.0.0.0" })},
			{"loopback cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "127.0.0.1" })},
			{"multicast cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "224.0.0.1" })},
			{"broadcast cluster_ip", mutate(func(s *ServiceRecord) { s.ClusterIP = "255.255.255.255" })},
			{"invalid session_affinity", mutate(func(s *ServiceRecord) { s.SessionAffinity = "clientip" })},
			{"whitespace session_affinity", mutate(func(s *ServiceRecord) { s.SessionAffinity = " ClientIP " })},
			{"no ports", mutate(func(s *ServiceRecord) { s.Ports = nil })},
			{"empty ports slice", mutate(func(s *ServiceRecord) { s.Ports = []ServicePort{} })},
			{"port zero", mutate(func(s *ServiceRecord) { s.Ports[0].Port = 0 })},
			{"port negative", mutate(func(s *ServiceRecord) { s.Ports[0].Port = -1 })},
			{"port > 65535", mutate(func(s *ServiceRecord) { s.Ports[0].Port = 65536 })},
			{"target_port negative", mutate(func(s *ServiceRecord) { s.Ports[0].TargetPort = -1 })},
			{"target_port > 65535", mutate(func(s *ServiceRecord) { s.Ports[0].TargetPort = 65536 })},
			{"invalid protocol", mutate(func(s *ServiceRecord) { s.Ports[0].Protocol = "sctp" })},
			{"duplicate port and protocol", mutate(func(s *ServiceRecord) {
				s.Ports = []ServicePort{
					{Name: "p1", Protocol: "", Port: 80, TargetPort: 8080},
					{Name: "p2", Protocol: "TCP", Port: 80, TargetPort: 8081},
				}
			})},
			{"duplicate port name", mutate(func(s *ServiceRecord) {
				s.Ports = []ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80},
					{Name: "http", Protocol: "tcp", Port: 8080},
				}
			})},
			{"invalid port name uppercase", mutate(func(s *ServiceRecord) { s.Ports[0].Name = "HTTP" })},
			{"invalid port name whitespace", mutate(func(s *ServiceRecord) { s.Ports[0].Name = " http " })},
			{"invalid selector key", mutate(func(s *ServiceRecord) { s.Selector = map[string]string{"bad key": "v"} })},
		}

		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				if err := ValidateServiceRecord(tc.svc); err == nil {
					t.Fatalf("expected error for %s, got nil", tc.name)
				}
			})
		}
	})
}

func TestServiceMatchSelector(t *testing.T) {
	if MatchServiceSelector(nil, map[string]string{"app": "web"}) {
		t.Fatalf("nil selector must return false (never select all containers)")
	}
	if MatchServiceSelector(map[string]string{}, map[string]string{"app": "web"}) {
		t.Fatalf("empty selector must return false (never select all containers)")
	}
	if MatchServiceSelector(map[string]string{}, nil) {
		t.Fatalf("empty selector with nil labels must return false")
	}

	sel := map[string]string{"app": "web", "tier": "frontend"}
	if !MatchServiceSelector(sel, map[string]string{"app": "web", "tier": "frontend", "env": "prod"}) {
		t.Fatalf("expected superset labels to match selector")
	}
	if MatchServiceSelector(sel, map[string]string{"app": "web"}) {
		t.Fatalf("expected partial labels to return false")
	}
	if MatchServiceSelector(sel, map[string]string{"app": "web", "tier": "backend"}) {
		t.Fatalf("expected mismatched label value to return false")
	}
	if MatchServiceSelector(map[string]string{"flag": ""}, map[string]string{"other": "1"}) {
		t.Fatalf("expected missing empty-value key to return false")
	}
	if !MatchServiceSelector(map[string]string{"flag": ""}, map[string]string{"flag": ""}) {
		t.Fatalf("expected present empty-value key to match")
	}
}

func TestServiceResolveContainerHostPort(t *testing.T) {
	ctr := ContainerRecord{
		ID: "ctr-1",
		AssignedPorts: []PortMapping{
			{ContainerPort: 80, HostPort: 30080, Protocol: ""},
			{ContainerPort: 53, HostPort: 30053, Protocol: "UDP"},
			{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
		},
	}

	hp, ok := ResolveContainerHostPort(ctr, 80, "TCP")
	if !ok || hp != 30080 {
		t.Fatalf("ResolveContainerHostPort(80, TCP) = (%d, %v), want (30080, true)", hp, ok)
	}
	hp, ok = ResolveContainerHostPort(ctr, 80, "")
	if !ok || hp != 30080 {
		t.Fatalf("ResolveContainerHostPort(80, '') = (%d, %v), want (30080, true)", hp, ok)
	}
	hp, ok = ResolveContainerHostPort(ctr, 53, "udp")
	if !ok || hp != 30053 {
		t.Fatalf("ResolveContainerHostPort(53, udp) = (%d, %v), want (30053, true)", hp, ok)
	}
	if hp, ok := ResolveContainerHostPort(ctr, 53, "tcp"); ok || hp != 0 {
		t.Fatalf("ResolveContainerHostPort(53, tcp) = (%d, %v), want (0, false)", hp, ok)
	}
	if hp, ok := ResolveContainerHostPort(ctr, 8080, "tcp"); ok || hp != 0 {
		t.Fatalf("expected HostPort==0 to return (0, false), got (%d, %v)", hp, ok)
	}
	if hp, ok := ResolveContainerHostPort(ctr, 0, "tcp"); ok || hp != 0 {
		t.Fatalf("expected targetPort==0 to return (0, false), got (%d, %v)", hp, ok)
	}
}

func TestServiceValidateCIDR(t *testing.T) {
	ipNet, err := ValidateServiceCIDR(DefaultServiceCIDR)
	if err != nil {
		t.Fatalf("expected DefaultServiceCIDR valid, got: %v", err)
	}
	if ipNet == nil || ipNet.String() != "10.96.0.0/16" || !ipNet.Contains(net.ParseIP("10.96.0.10")) {
		t.Fatalf("unexpected parsed IPNet: %v", ipNet)
	}

	for _, valid := range []string{"10.0.0.0/8", "172.16.1.0/29"} {
		if _, err := ValidateServiceCIDR(valid); err != nil {
			t.Fatalf("expected CIDR %q valid, got: %v", valid, err)
		}
	}

	invalidCIDRs := []string{
		"",
		"10.96.0.0",
		"10.0.0.0/7",
		"10.96.0.0/30",
		"10.96.0.0/31",
		"10.96.0.0/32",
		"fd00::/64",
		"::ffff:10.96.0.0/112",
	}
	for _, bad := range invalidCIDRs {
		if _, err := ValidateServiceCIDR(bad); err == nil {
			t.Fatalf("expected CIDR %q to be rejected", bad)
		}
	}
}

func TestServiceAndEndpointsCloneIsolation(t *testing.T) {
	now := time.Now().UTC()
	svc := ServiceRecord{
		ID:              "svc-1",
		Namespace:       "team-a",
		Name:            "web",
		ClusterIP:       "10.96.0.10",
		Ports:           []ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
		Selector:        map[string]string{"app": "web"},
		SessionAffinity: SessionAffinityNone,
		Version:         3,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	clonedSvc := CloneServiceRecord(svc)
	if !reflect.DeepEqual(clonedSvc, svc) {
		t.Fatalf("cloned ServiceRecord mismatch: %+v vs %+v", clonedSvc, svc)
	}
	clonedSvc.Ports[0].Port = 9090
	clonedSvc.Selector["app"] = "other"
	if svc.Ports[0].Port != 80 || svc.Selector["app"] != "web" {
		t.Fatalf("CloneServiceRecord mutated original record")
	}

	ep := EndpointsRecord{
		ServiceID: "svc-1",
		Namespace: "team-a",
		Name:      "web",
		ReadyAddresses: []EndpointAddress{
			{ContainerID: "ctr-1", NodeID: "node-1", PodIP: "10.244.1.2", HostIP: "192.168.1.10", HostPort: 30080, TargetPort: 8080},
		},
		NotReadyAddresses: []EndpointAddress{
			{ContainerID: "ctr-2", NodeID: "node-2", PodIP: "10.244.2.3", HostIP: "192.168.1.11", HostPort: 30081, TargetPort: 8080},
		},
		Version:   2,
		UpdatedAt: now,
	}
	clonedEp := CloneEndpointsRecord(ep)
	if !reflect.DeepEqual(clonedEp, ep) {
		t.Fatalf("cloned EndpointsRecord mismatch: %+v vs %+v", clonedEp, ep)
	}
	clonedEp.ReadyAddresses[0].HostPort = 11111
	clonedEp.NotReadyAddresses[0].ContainerID = "mutated"
	if ep.ReadyAddresses[0].HostPort != 30080 || ep.NotReadyAddresses[0].ContainerID != "ctr-2" {
		t.Fatalf("CloneEndpointsRecord mutated original record")
	}
}
