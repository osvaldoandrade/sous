package runtime

import (
	"maps"
	"testing"
)

// The secrets of a context are those of the last WithEnv: an invocation
// without secrets that runs under the context of one with secrets, as a
// function called with cs.invoke runs inside the invoker, sees none of them.
func TestWithEnvReplacesTheSecretsOfTheContext(t *testing.T) {
	caller := WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t"})
	if got := EnvFromContext(WithEnv(caller, nil)); len(got) != 0 {
		t.Fatalf("an invocation without secrets sees %v", got)
	}
	if got := EnvFromContext(WithEnv(caller, map[string]string{"OTHER": "x"})); !maps.Equal(got, map[string]string{"OTHER": "x"}) {
		t.Fatalf("an invocation with its own secrets sees %v", got)
	}
	// Without secrets anywhere, the context is the one given.
	if ctx := t.Context(); WithEnv(ctx, nil) != ctx {
		t.Fatal("WithEnv without secrets wrapped a context that carries none")
	}
}
