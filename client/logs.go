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
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// errNoTrailer is the cause of the error of a log stream cut before its
// trailer.
var errNoTrailer = errors.New("the log stream ended before its trailer")

// followGraceReads is how many more times Follow reads a log, once the
// activation ended, after a page without a line: minPollPause apart, then
// twice as long each time. Its log is stored with its end or right after it.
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
// is there once the activation ended; until then a page holds the lines
// written while the function runs, when its log is live, and is empty
// otherwise.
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
// with its offset, page after page, to the end of what is stored. The log is
// there once the activation ended: for one that has not, List yields the
// lines written so far of a live log and nothing of another, and Follow
// waits. An error is yielded last.
func (s *LogsService) List(ctx context.Context, activationID string, opts ListOptions) iter.Seq2[api.LogEntry, error] {
	return func(yield func(api.LogEntry, error) bool) {
		for {
			page, err := s.page(ctx, activationID, opts, 0)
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
// trailer says eof, or the activation ended and its log holds no more. Each
// read of the log asks the server to hold its answer until there is a line
// (?wait=), so that the lines of a function whose log is live come as they
// are written; after a page without one, the activation is read to learn
// whether it ended. Once it did, its log, which is stored with its end or
// right after it, is read again at once, and after a page without a line
// three more times at most, 100, 200 and 400 ms apart. An error is yielded
// last, the error of ctx included when it ends first.
func (s *LogsService) Follow(ctx context.Context, activationID string, opts ListOptions) iter.Seq2[api.LogEntry, error] {
	return func(yield func(api.LogEntry, error) bool) {
		fail := func(err error) { yield(api.LogEntry{}, err) }
		f := follower{s: s, activationID: activationID, read: opts.Cursor != "", pause: minPollPause}
		for {
			started := s.c.t.now()
			hold := time.Duration(0)
			if !f.ended {
				hold = s.c.hold(ctx, maxHold)
			}
			page, err := s.page(ctx, activationID, opts, hold)
			if err != nil {
				fail(err)
				return
			}
			for _, entry := range page.entries {
				f.read = true
				if !yield(entry, nil) {
					return
				}
			}
			opts.Cursor = page.next(opts.Cursor)
			switch {
			case page.trailer.EOF:
				return
			case len(page.entries) > 0:
				f.pause = minPollPause
				continue
			}
			if err := f.afterEmptyPage(ctx, started); err != nil {
				fail(err)
				return
			}
			if f.done {
				return
			}
		}
	}
}

// follower is where a Follow stands between two reads of a log.
type follower struct {
	s            *LogsService
	activationID string
	// read says that the follower has read lines of the log, or started
	// past some.
	read bool
	// ended says that the activation has its final state; emptyAfterEnd
	// counts the empty pages read since.
	ended         bool
	emptyAfterEnd int
	// pause is the next wait before a read that the server would answer at
	// once; done says that the log will hold no more.
	pause time.Duration
	done  bool
}

// afterEmptyPage decides what follows a page without a line, of a log that
// is not whole, read from started on. While the activation runs, the server
// held the read until its wait was over, and the activation is read to learn
// whether it ended. A server that answered at once is not asked again at
// once. Once the activation ended, its log is stored with its end or right
// after it: it is read again three more times at most, 100, 200 and 400 ms
// apart, counted from the end whatever lines come between.
func (f *follower) afterEmptyPage(ctx context.Context, started time.Time) error {
	c := f.s.c
	if f.ended {
		f.emptyAfterEnd++
		if f.emptyAfterEnd > followGraceReads {
			f.done = true
			return nil
		}
		return f.sleep(ctx, minPollPause<<(f.emptyAfterEnd-1))
	}
	activation, err := c.Activations.wait(ctx, f.activationID, 0, nil)
	switch {
	case err == nil:
		f.ended = final(activation.Status)
	case ErrorCodeOf(err) == api.CodeNotFound && f.read:
		// A call whose caller waits is on record only once it ended; the
		// live log of one that runs is there before.
	default:
		return err
	}
	if f.ended || c.t.now().Sub(started) >= minHold {
		return nil
	}
	return f.wait(ctx)
}

// wait pauses before the next read, and doubles the pause up to its bound.
func (f *follower) wait(ctx context.Context) error {
	if err := f.sleep(ctx, f.pause); err != nil {
		return err
	}
	f.pause = min(2*f.pause, maxPollPause)
	return nil
}

// sleep pauses for d before the next read.
func (f *follower) sleep(ctx context.Context, d time.Duration) error {
	if err := f.s.c.t.sleep(ctx, d); err != nil {
		return fmt.Errorf("sous: follow the log of %s: %w", f.activationID, err)
	}
	return nil
}

// page reads a page of a log as NDJSON, asking the server to hold the read
// for up to hold while there is no line; zero asks for the page at once.
func (s *LogsService) page(ctx context.Context, activationID string, opts ListOptions, hold time.Duration) (logPage, error) {
	path, err := s.c.tenantPath("/activations/%s/logs", activationID)
	if err != nil {
		return logPage{}, err
	}
	query := url.Values{"format": {"ndjson"}}
	if hold > 0 {
		query = waitQuery(hold)
		query.Set("format", "ndjson")
	}
	c := &call{method: http.MethodGet, path: path, query: opts.values(query), accept: contentTypeNDJSON}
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
