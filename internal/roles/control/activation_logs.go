package control

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/activations"
)

// negotiateLogStream returns the streaming mode requested by the client:
// "ndjson" for application/x-ndjson, "sse" for text/event-stream, "" for the
// default JSON envelope. The ?format= query parameter wins over the Accept
// header so CLIs can opt in without juggling headers.
func negotiateLogStream(r *http.Request) string {
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))) {
	case "ndjson":
		return "ndjson"
	case "sse":
		return "sse"
	}
	accept := strings.ToLower(r.Header.Get("Accept"))
	if strings.Contains(accept, "application/x-ndjson") {
		return "ndjson"
	}
	if strings.Contains(accept, "text/event-stream") {
		return "sse"
	}
	return ""
}

// logEntriesOf are the entries of a page of a log, each with its offset.
func logEntriesOf(page activations.Logs) []api.LogEntry {
	entries := make([]api.LogEntry, len(page.Lines))
	for i, line := range page.Lines {
		entries[i] = api.LogEntry{Offset: page.First + int64(i), Line: line}
	}
	return entries
}

// logTrailerOf is what ends a page of a log streamed: where the next page
// starts, and whether there is one.
func logTrailerOf(page activations.Logs) api.LogTrailer {
	return api.LogTrailer{EOF: page.EOF, NextCursor: encodeCursor(page.Next), Truncated: page.Truncated}
}

// writeLogsNDJSON answers a page of a log as NDJSON: a LogEntry per line of
// the log, each on a line of its own whatever line breaks it holds, and the
// LogTrailer last.
func writeLogsNDJSON(w http.ResponseWriter, page activations.Logs) {
	var out bytes.Buffer
	for _, entry := range logEntriesOf(page) {
		out.Write(compactJSON(entry))
		out.WriteByte('\n')
	}
	out.Write(compactJSON(logTrailerOf(page)))
	out.WriteByte('\n')
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out.Bytes())
}

// writeLogsSSE answers a page of a log as Server-Sent Events: an event log
// per line of the log, then an event trailer. The data of each event is the
// JSON of a LogEntry or of the LogTrailer, in which a line break of the log
// is escaped, so that it cannot end the event.
func writeLogsSSE(w http.ResponseWriter, page activations.Logs) {
	var out bytes.Buffer
	for _, entry := range logEntriesOf(page) {
		writeEvent(&out, "log", entry)
	}
	writeEvent(&out, "trailer", logTrailerOf(page))
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out.Bytes())
}

// writeEvent writes a Server-Sent Event whose data is the JSON of data, on a
// single line.
func writeEvent(out *bytes.Buffer, event string, data any) {
	out.WriteString("event: ")
	out.WriteString(event)
	out.WriteString("\ndata: ")
	out.Write(compactJSON(data))
	out.WriteString("\n\n")
}

// compactJSON is the JSON of v on one line. The values of package api always
// encode.
func compactJSON(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}
