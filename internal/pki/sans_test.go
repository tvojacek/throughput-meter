package pki

import (
	"net"
	"reflect"
	"testing"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

func TestTargetSANs(t *testing.T) {
	tests := []struct {
		name    string
		target  inventory.Target
		wantDNS []string
		wantIP  []string
	}{
		{"host equals name", inventory.Target{Name: nameTarget, URI: testTargetURL}, []string{nameTarget}, nil},
		{"host differs from name", inventory.Target{Name: "a", URI: "https://target.example.com:8443"}, []string{"target.example.com"}, nil},
		{"no port", inventory.Target{Name: nameTarget, URI: "https://target"}, []string{nameTarget}, nil},
		{"ipv4", inventory.Target{Name: "local", URI: "https://127.0.0.1:8443"}, nil, []string{"127.0.0.1"}},
		{"ipv6", inventory.Target{Name: "local6", URI: "https://[::1]:8443"}, nil, []string{"::1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dns, ips, err := targetSANs(tc.target)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(dns, tc.wantDNS) {
				t.Errorf("dns = %v, want %v", dns, tc.wantDNS)
			}
			var want []net.IP
			for _, s := range tc.wantIP {
				want = append(want, net.ParseIP(s))
			}
			if len(ips) != len(want) {
				t.Fatalf("ips = %v, want %v", ips, want)
			}
			for i := range ips {
				if !ips[i].Equal(want[i]) {
					t.Errorf("ip[%d] = %v, want %v", i, ips[i], want[i])
				}
			}
		})
	}
}
