package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/url"

	"github.com/osvaldoandrade/sous/api"
)

// errNoTrailer is the cause of the error of a log stream cut before its
// trailer.
var errNoTrailer = errors.New("the log stream ended before its trailer")

// followGraceReads is how many empty pages Follow reads, at growing pauses,
// once the activation ended: its log is stored with its end or right after it.
const followGraceReads = 3

// LogsService reads and follows the logs of the activations of the client's
// tenant. ListPage reads a page of a log as the JSON answer of the
// operation; List and Follow read it as NDJSON, an api.LogEntry per line of
// the log and an api.LogTrailer last, and yield the entries.
type LogsService struct{ c *Client }

// logPage is a page of a log in NDJSON, as one request reads it.
type logPage struct {
	entries []api.LogEntry
	trailer api.LogTrailer
}

// next returns the cursor of the page after p, which was read from cursor.
func (p logPage) next(cursor string) string {
	switch {
	case p.trailer.NextCursor != "":
		return p.trailer.NextCursor
	case len(p.entries) > 0:
		// A trailer without a cursor would read the page again.
		return itoa64(p.entries[len(p.entries)-1].Offset + 1)
	}
	return cursor
}

// ListPage reads a page of the log of an activation from opts.Cursor, a line
// offset, on: the JSON answer of the operation, its lines in Chunks. The log
// is there once the activation ended; until then a page is empty.
// NextCursor is empty when the page holds fewer lines than its limit, and
// Truncated says that the log reached its size limit and was cut.
func (s *LogsService) ListPage(ctx context.Context, activationID string, opts ListOptions) (api.ActivationLogs, error) {
	out := api.ActivationLogs{Chunks: []string{}}
	path, err := s.c.tenantPath("/activations/%s/logs", activationID)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, opts.values(nil), &out, nil)
	if out.Chunks == nil {
		out.Chunks = []string{}
	}
	return out, err
}

// List yields the lines of the log of an activation from opts.Cursor on, each
// with its offset, page after page, to the end of the log. The log is there
// once the activation ended: for one that has not, List yields nothing, and
// Follow waits. An error is yielded last.
func (s *LogsService) List(ctx context.Context, activationID string, opts ListOptions) iter.Seq2[api.LogEntry, error] {
	return func(yield func(api.LogEntry, error) bool) {
		for {
			page, err := s.page(ctx, activationID, opts)
			if err != nil {
				yield(api.LogEntry{}, err)
				return
			}
			for _, entry := range page.entries {
				if !yield(entry, nil) {
					return
				}
			}
			next := page.next(opts.Cursor)
			// An empty page is the end of what there is to read now; a cursor
			// that does not move would read the same page forever.
			if page.trailer.EOF || len(page.entries) == 0 || next == opts.Cursor {
				return
			}
			opts.Cursor = next
		}
	}
}

// Follow yields the lines of the log of an activation from opts.Cursor on,
// and waits for more while the activation runs, until the log ends: its
// trailer says eof, or the activation ended and its log holds no more. An
// error is yielded last, the error of ctx included when it ends first.
func (s *LogsService) Follow(ctx context.Context, activationID string, opts ListOptions) iter.Seq2[api.LogEntry, error] {
	return func(yield func(api.LogEntry, error) bool) {
		fail := func(err error) { yield(api.LogEntry{}, err) }
		ended := false
		emptyAfterEnd := 0
		pause := minPollPause
		for {
			page, err := s.page(ctx, activationID, opts)
			if err != nil {
				fail(err)
				return
			}
			for _, entry := range page.entries {
				if !yield(entry, nil) {
					return
				}
			}
			opts.Cursor = page.next(opts.Cursor)
			switch {
			case page.trailer.EOF:
				return
			case len(page.entries) > 0:
				continue
			case ended:
				emptyAfterEnd++
				if emptyAfterEnd > followGraceReads {
					return
				}
				if err := s.c.t.sleep(ctx, pause); err != nil {
					fail(fmt.Errorf("sous: follow the log of %s: %w", activationID, err))
					return
				}
				pause = min(2*pause, maxPollPause)
				continue
			}
			activation, err := s.c.Activations.wait(ctx, activationID, s.c.hold(ctx), nil)
			if err != nil {
				fail(err)
				return
			}
			ended = final(activation.Status)
		}
	}
}

// page reads a page of a log as NDJSON.
func (s *LogsService) page(ctx context.Context, activationID string, opts ListOptions) (logPage, error) {
	path, err := s.c.tenantPath("/activations/%s/logs", activationID)
	if err != nil {
		return logPage{}, err
	}
	c := &call{method: http.MethodGet, path: path, query: opts.values(url.Values{"format": {"ndjson"}}), accept: contentTypeNDJSON}
	a, err := s.c.t.do(ctx, c, nil)
	if err != nil {
		return logPage{}, err
	}
	page, err := parseLogStream(a.body)
	if err != nil {
		return logPage{}, fmt.Errorf("sous: %s: %w", c, err)
	}
	return page, nil
}

// parseLogStream reads a page of a log in NDJSON: a LogEntry per line, then
// the LogTrailer. A line of another kind, which a later server may add, is
// skipped.
func parseLogStream(body []byte) (logPage, error) {
	page := logPage{entries: []api.LogEntry{}}
	trailer := false
	for line := range bytes.Lines(body) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if trailer {
			return logPage{}, errors.New("the log stream goes on after its trailer")
		}
		var item struct {
			Offset     *int64 `json:"offset"`
			Line       string `json:"line"`
			EOF        *bool  `json:"eof"`
			NextCursor string `json:"next_cursor"`
			Truncated  bool   `json:"truncated"`
		}
		if err := json.Unmarshal(line, &item); err != nil {
			return logPage{}, fmt.Errorf("decode the log stream: %w", err)
		}
		switch {
		case item.EOF != nil:
			trailer = true
			page.trailer = api.LogTrailer{EOF: *item.EOF, NextCursor: item.NextCursor, Truncated: item.Truncated}
		case item.Offset != nil:
			page.entries = append(page.entries, api.LogEntry{Offset: *item.Offset, Line: item.Line})
		}
	}
	if !trailer {
		return logPage{}, errNoTrailer
	}
	return page, nil
}
