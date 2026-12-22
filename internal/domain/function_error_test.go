package domain

import (
	"strings"
	"testing"
)

func TestValidateFunctionErrorCode(t *testing.T) {
	for _, tc := range []struct {
		code string
		ok   bool
	}{
		{"CARD_DECLINED", true},
		{"payment.declined", true},
		{"E-42", true},
		{"a", true},
		{strings.Repeat("A", 64), true},
		{strings.Repeat("A", 65), false},
		{"", false},
		{"_X", false},
		{"9LIVES", false},
		{"with space", false},
		{"CS_RUNTIME_TIMEOUT", false},
		{"cs_mine", false},
		{"CSV_ROW", true},
	} {
		if err := ValidateFunctionErrorCode(tc.code); (err == nil) != tc.ok {
			t.Errorf("%q: %v, want ok=%v", tc.code, err, tc.ok)
		}
	}
}
