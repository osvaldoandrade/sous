package doccheck

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

var updateSite = flag.Bool("update-site", false, "write the numbers of test/stack/results/sync.json into index.html")

// benchValues are the numbers of the recorded benchmark as the site shows
// them, by the key of their data-bench attribute.
func benchValues(t *testing.T, root string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "test", "stack", "results", "sync.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Measured string `json:"measured"`
		Machine  string `json:"machine"`
		Calls    int    `json:"calls"`
		Layouts  []struct {
			Name    string  `json:"name"`
			Callers int     `json:"callers"`
			P50     float64 `json:"p50_ms"`
			P95     float64 `json:"p95_ms"`
		} `json:"layouts"`
		DurableWrite struct {
			P50 float64 `json:"p50_ms"`
			P95 float64 `json:"p95_ms"`
		} `json:"durable_write"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if result.Calls == 0 || len(result.Layouts) == 0 {
		t.Fatalf("the recorded benchmark is empty: %s", raw)
	}
	ms := func(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }
	values := map[string]string{
		"measured":          result.Measured,
		"machine":           result.Machine,
		"calls":             strconv.Itoa(result.Calls),
		"durable write|p50": ms(result.DurableWrite.P50),
		"durable write|p95": ms(result.DurableWrite.P95),
	}
	for _, l := range result.Layouts {
		values[fmt.Sprintf("%s|%d|p50", l.Name, l.Callers)] = ms(l.P50)
		values[fmt.Sprintf("%s|%d|p95", l.Name, l.Callers)] = ms(l.P95)
	}
	return values
}

var benchSpan = regexp.MustCompile(`(<span data-bench="([^"]+)">)([^<]*)(</span>)`)

// The latency the site shows is the latency `make bench-sync-record` wrote
// down, every number of it. That target rewrites the page with
// -update-site after a run.
func TestTheSiteShowsTheRecordedBenchmark(t *testing.T) {
	root, err := Root()
	if err != nil {
		t.Fatal(err)
	}
	values := benchValues(t, root)
	path := filepath.Join(root, "index.html")
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	updated, problems := siteBench(string(page), values, *updateSite)
	if *updateSite && updated != string(page) {
		if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote the recorded benchmark into %s", path)
	}
	if len(problems) > 0 {
		t.Fatalf("%s\nrun: make bench-sync-record (or go test ./internal/doccheck -run %s -update-site)",
			strings.Join(problems, "\n"), t.Name())
	}
}

// siteBench compares the numbers of a page with the recorded ones. With
// update it returns the page with the recorded numbers instead, and reports
// only what a rewrite cannot fix.
func siteBench(page string, values map[string]string, update bool) (string, []string) {
	var problems []string
	shown := map[string]bool{}
	updated := benchSpan.ReplaceAllStringFunc(page, func(span string) string {
		m := benchSpan.FindStringSubmatch(span)
		key, got := m[2], m[3]
		want, ok := values[key]
		shown[key] = true
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("the page shows %q, which the benchmark does not record", key))
		case got != want && update:
			return m[1] + want + m[4]
		case got != want:
			problems = append(problems, fmt.Sprintf("%s: the page says %s, the benchmark %s", key, got, want))
		}
		return span
	})
	for key := range values {
		if !shown[key] {
			problems = append(problems, fmt.Sprintf("the page does not show %s", key))
		}
	}
	sort.Strings(problems)
	return updated, problems
}

func TestSiteBench(t *testing.T) {
	values := map[string]string{"a|1|p50": "7.3", "calls": "400"}
	page := `<span data-bench="a|1|p50">9.9</span> <span data-bench="gone">1</span>`
	_, problems := siteBench(page, values, false)
	want := []string{
		"a|1|p50: the page says 9.9, the benchmark 7.3",
		"the page does not show calls",
		`the page shows "gone", which the benchmark does not record`,
	}
	if strings.Join(problems, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(problems, "\n"), strings.Join(want, "\n"))
	}
	updated, problems := siteBench(page, values, true)
	if !strings.Contains(updated, `<span data-bench="a|1|p50">7.3</span>`) || len(problems) != 2 {
		t.Fatalf("update: %s %q", updated, problems)
	}
}
