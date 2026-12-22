package runtime

import "testing"

// The manifest's http.allowHosts is matched whatever the case of the host,
// by every runtime (see HostCheck). Moved here from the cs-wasm tests when
// both runtimes came to share the check.
func TestHTTPHostAllowed(t *testing.T) {
	allowHosts := []string{"api.example.com", "other.example"}
	tests := []struct {
		host string
		want bool
	}{
		{"api.example.com", true},
		{"API.EXAMPLE.COM", true},
		{"other.example", true},
		{"blocked.example", false},
		{"", false},
	}
	for _, tc := range tests {
		if got := hostAllowed(allowHosts, tc.host); got != tc.want {
			t.Errorf("host=%q allowed=%v want=%v", tc.host, got, tc.want)
		}
	}
}
