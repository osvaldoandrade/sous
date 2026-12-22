package activations

import (
	"context"
	"testing"
)

// wholeLog is a store whose log is complete.
type wholeLog struct{ store }

func (s *wholeLog) ListLogs(ctx context.Context, tenant, id string, offset, limit int64) (LogPage, error) {
	page, err := s.store.ListLogs(ctx, tenant, id, offset, limit)
	page.End = page.Next >= int64(len(s.lines))
	return page, err
}

// A page says where it starts, and EOF only when the store says the log is
// complete and the page reaches its end: a full page is not the end of a log
// that goes on, and nothing is the end of a log that is not complete.
func TestAPageSaysWhetherItEndsTheLog(t *testing.T) {
	whole := &wholeLog{store{lines: []string{"a", "b", "c"}}}
	for offset, eof := range map[int64]bool{0: false, 1: true, 3: true} {
		page, err := New(whole).Logs(context.Background(), "t", "a1", offset, 2)
		if err != nil || page.First != offset || page.EOF != eof {
			t.Errorf("from %d: first %d, EOF %v, %v", offset, page.First, page.EOF, err)
		}
	}
	running := &store{lines: []string{"a"}}
	if page, _ := New(running).Logs(context.Background(), "t", "a1", -4, 2); page.EOF || page.First != 0 {
		t.Fatalf("a log that is not complete: %+v", page)
	}
}
