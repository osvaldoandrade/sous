package paging

import (
	"errors"
	"slices"
	"strconv"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func TestParseTakesTheDefaultAndRefusesWhatIsOutOfRange(t *testing.T) {
	r, err := Parse("", "")
	if err != nil || r.Limit != DefaultLimit || r.After != "" {
		t.Fatalf("Parse(\"\", \"\") = %+v, %v", r, err)
	}
	for _, bad := range []string{"0", "-1", strconv.Itoa(MaxLimit + 1), "ten"} {
		_, err := Parse(bad, "")
		var coded *cserrors.CSError
		if !errors.As(err, &coded) || coded.Code != cserrors.CSValidationFailed {
			t.Errorf("limit %q: error = %v, want CS_VALIDATION_FAILED", bad, err)
		}
	}
	for _, bad := range []string{"%%%", "bm90LWEtY3Vyc29y"} { // not base64; base64 of "not-a-cursor"
		if _, err := Parse("", bad); err == nil {
			t.Errorf("cursor %q was accepted", bad)
		}
	}
}

func TestSliceWalksEveryItemOnceAcrossPages(t *testing.T) {
	var items []string
	for i := range 23 {
		items = append(items, "item-"+strconv.Itoa(100+i))
	}
	var seen []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatal("the pages never end")
		}
		r, err := Parse("5", cursor)
		if err != nil {
			t.Fatal(err)
		}
		page, next := Slice(items, func(s string) string { return s }, r)
		seen = append(seen, page...)
		if next == "" {
			break
		}
		cursor = next
	}
	if !slices.Equal(seen, items) {
		t.Fatalf("walked %v, want %v", seen, items)
	}
}

func TestTheLastPageHasNoCursor(t *testing.T) {
	r, _ := Parse("3", "")
	if _, next := Slice([]string{"a", "b", "c"}, func(s string) string { return s }, r); next != "" {
		t.Fatalf("a page that holds the rest has the cursor %q", next)
	}
	if page, next := Slice([]string{}, func(s string) string { return s }, r); len(page) != 0 || next != "" {
		t.Fatalf("an empty list gave %v, %q", page, next)
	}
}
