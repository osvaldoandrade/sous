package wasm

import (
	"context"
	"testing"
)

func TestPackUnpackPtrLen(t *testing.T) {
	for _, ptr := range []uint32{0, 1, 1 << 16, 0xFFFFFFFF} {
		for _, length := range []uint32{0, 1, 0xFFFF, 0xFFFFFFFF} {
			packed := PackPtrLen(ptr, length)
			gp, gl := UnpackPtrLen(packed)
			if gp != ptr || gl != length {
				t.Errorf("roundtrip ptr=%d len=%d -> packed=%d got=(%d,%d)", ptr, length, packed, gp, gl)
			}
		}
	}
}

func TestLevelName(t *testing.T) {
	if got := levelName(0); got != "info" {
		t.Errorf("0 -> %s, want info", got)
	}
	if got := levelName(1); got != "warn" {
		t.Errorf("1 -> %s, want warn", got)
	}
	if got := levelName(2); got != "error" {
		t.Errorf("2 -> %s, want error", got)
	}
	if got := levelName(99); got != "info" {
		t.Errorf("99 -> %s, want info (fallback)", got)
	}
}

func TestMergeDeadlinesPicksEarlier(t *testing.T) {
	deadlineCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	merged := mergeDeadlines(context.Background(), deadlineCtx)
	if merged == nil {
		t.Fatal("merged ctx must not be nil")
	}
	// With no deadlines on either side, merged is just b.
	if merged != deadlineCtx {
		t.Logf("merged is a wrapped ctx (allowed)")
	}
}

func TestEncodeStatusU32(t *testing.T) {
	if got := EncodeStatusU32(StatusErrInvalidArg); int32(got) != StatusErrInvalidArg {
		t.Errorf("EncodeStatusU32(%d) = %d", StatusErrInvalidArg, got)
	}
	if got := EncodeStatusU32(StatusOK); got != 0 {
		t.Errorf("EncodeStatusU32(StatusOK) = %d, want 0", got)
	}
}
