package config

import (
	"strings"
	"testing"
)

// cs_invoker_pool.limits.invoke_depth bounds how deep functions call each
// other: 8 when the configuration does not say, and from 1 to
// MaxInvokeDepth when it does.
func TestTheDepthOfCallsBetweenFunctions(t *testing.T) {
	cfg := validConfigForTests()
	if got := cfg.CSInvokerPool.InvokeDepth(); got != DefaultInvokeDepth || DefaultInvokeDepth != 8 {
		t.Fatalf("the depth of a configuration that does not say is %d", got)
	}
	for _, n := range []int{1, 3, MaxInvokeDepth} {
		cfg.CSInvokerPool.Limits.InvokeDepth = n
		if err := cfg.Validate(); err != nil || cfg.CSInvokerPool.InvokeDepth() != n {
			t.Fatalf("invoke_depth %d: %v, depth %d", n, err, cfg.CSInvokerPool.InvokeDepth())
		}
	}
	for _, n := range []int{-1, MaxInvokeDepth + 1} {
		cfg.CSInvokerPool.Limits.InvokeDepth = n
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "cs_invoker_pool.limits.invoke_depth") {
			t.Fatalf("invoke_depth %d: %v", n, err)
		}
	}
}
