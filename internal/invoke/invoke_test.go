package invoke

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestExtendWriteDeadline(t *testing.T) {
	for name, tc := range map[string]struct {
		writeTimeout time.Duration
		want         error
	}{
		// A server without a write timeout gets none.
		"no write timeout": {writeTimeout: 0},
		// A writer that cannot move its deadline says so.
		"a writer without a connection": {writeTimeout: time.Second, want: http.ErrNotSupported},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ExtendWriteDeadline(httptest.NewRecorder(), time.Now(), tc.writeTimeout); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}
