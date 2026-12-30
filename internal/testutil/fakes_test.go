package testutil

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

var contextType = reflect.TypeOf((*context.Context)(nil)).Elem()

func TestFakePersistence_DefaultBehavior(t *testing.T) {
	f := &FakePersistence{}

	ctx := context.Background()
	if err := f.Close(); err != nil {
		t.Fatalf("Close default returned error: %v", err)
	}
	if err := f.Ping(ctx); err != nil {
		t.Fatalf("Ping default returned error: %v", err)
	}

	if rec, err := f.GetFunction(ctx, "t", "n", "fn"); err != nil || rec.Name != "fn" || rec.DeletedAtMS != nil {
		t.Fatalf("GetFunction should answer a live function by default, got %+v, %v", rec, err)
	}
	if _, err := f.GetDraft(ctx, "t", "n", "fn", "drf"); err == nil {
		t.Fatal("GetDraft should return not implemented by default")
	}
	if _, err := f.GetVersion(ctx, "t", "n", "fn", 1); err == nil {
		t.Fatal("GetVersion should return not implemented by default")
	}
	if _, err := f.GetLatestVersion(ctx, "t", "n", "fn"); err == nil {
		t.Fatal("GetLatestVersion should return validation error by default")
	}
	if _, err := f.GetAlias(ctx, "t", "n", "fn", "a"); err == nil {
		t.Fatal("GetAlias should return not implemented by default")
	}
	if _, err := f.GetActivation(ctx, "t", "act"); err == nil {
		t.Fatal("GetActivation should return not implemented by default")
	}
	// A schedule that was never stored is missing, and nothing else runs it.
	if _, err := f.GetSchedule(ctx, "t", "n", "s"); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("GetSchedule default returned %v, want persistence.ErrNotFound", err)
	}
	if began, err := f.BeginScheduleRun(ctx, "t", "n", "s", "holder", time.Minute); err != nil || !began {
		t.Fatalf("BeginScheduleRun default got (%v, %v), want (true, nil)", began, err)
	}
	if err := f.EndScheduleRun(ctx, "t", "n", "s", "holder"); err != nil {
		t.Fatalf("EndScheduleRun default returned error: %v", err)
	}
	if err := f.RecordActivation(ctx, domain.Activation{ActivationID: "act"}, []string{"line"}, time.Hour); err != nil {
		t.Fatalf("RecordActivation default returned error: %v", err)
	}
	if err := f.SaveActivationLogs(ctx, domain.Activation{Tenant: "t", ActivationID: "act"}, []string{"line"}, time.Hour); err != nil {
		t.Fatalf("SaveActivationLogs default returned error: %v", err)
	}
	if err := f.RecordActivations(ctx, []domain.FinishedActivation{{Activation: domain.Activation{ActivationID: "act"}}}); err != nil {
		t.Fatalf("RecordActivations default returned error: %v", err)
	}
	if err := f.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: "t", ActivationID: "act", Lines: []string{"line"}}); err != nil {
		t.Fatalf("AppendLiveLog default returned error: %v", err)
	}
	v, err := f.ResolveVersion(ctx, "t", "n", "fn", "", 9)
	if err != nil || v != 9 {
		t.Fatalf("ResolveVersion(version) got (%d, %v), want (9, nil)", v, err)
	}
	v, err = f.ResolveVersion(ctx, "t", "n", "fn", "prod", 0)
	if err != nil || v != 1 {
		t.Fatalf("ResolveVersion(alias default) got (%d, %v), want (1, nil)", v, err)
	}

	// Exercise all default method branches.
	invokeAllMethods(t, f, nil)
}

func TestFakePersistence_FunctionDelegationForAllMethods(t *testing.T) {
	f := &FakePersistence{}
	calls := setAllFunctionFields(t, f)

	invokeAllMethods(t, f, nil)

	for field, count := range calls {
		if count == 0 {
			t.Fatalf("function field %s was not invoked", field)
		}
	}
}

// The fake keeps no records, so a create finds every name free and a replace
// finds the record it was given: without functions of their own, both store
// as the put of their record does.
func TestFakePersistence_CreateAndReplaceStoreAsThePut(t *testing.T) {
	ctx := context.Background()
	want := errors.New("boom")
	var put []string
	f := &FakePersistence{
		PutScheduleFn: func(_ context.Context, rec domain.Schedule) error {
			put = append(put, "schedule "+rec.Name)
			return want
		},
		PutWorkerBindingFn: func(_ context.Context, rec domain.WorkerBinding) error {
			put = append(put, "worker "+rec.Name)
			return want
		},
		PutSubscriptionBindingFn: func(_ context.Context, rec domain.Subscription) error {
			put = append(put, "subscription "+rec.Name)
			return want
		},
	}
	for _, call := range []struct {
		name string
		do   func() error
	}{
		{"CreateSchedule", func() error { return f.CreateSchedule(ctx, domain.Schedule{Name: "new"}) }},
		{"ReplaceSchedule", func() error {
			return f.ReplaceSchedule(ctx, domain.Schedule{Name: "read"}, domain.Schedule{Name: "next"})
		}},
		{"CreateWorkerBinding", func() error { return f.CreateWorkerBinding(ctx, domain.WorkerBinding{Name: "new"}) }},
		{"ReplaceWorkerBinding", func() error {
			return f.ReplaceWorkerBinding(ctx, domain.WorkerBinding{Name: "read"}, domain.WorkerBinding{Name: "next"})
		}},
		{"CreateSubscriptionBinding", func() error { return f.CreateSubscriptionBinding(ctx, domain.Subscription{Name: "new"}) }},
		{"ReplaceSubscriptionBinding", func() error {
			return f.ReplaceSubscriptionBinding(ctx, domain.Subscription{Name: "read"}, domain.Subscription{Name: "next"})
		}},
	} {
		if err := call.do(); !errors.Is(err, want) {
			t.Errorf("%s = %v, want what the put returns", call.name, err)
		}
	}
	if got, want := strings.Join(put, ", "), "schedule new, schedule next, worker new, worker next, subscription new, subscription next"; got != want {
		t.Fatalf("put %s, want %s", got, want)
	}

	// A function of its own answers instead of the put.
	f.CreateScheduleFn = func(context.Context, domain.Schedule) error { return persistence.ErrExists }
	f.ReplaceScheduleFn = func(context.Context, domain.Schedule, domain.Schedule) error { return persistence.ErrNotFound }
	if err := f.CreateSchedule(ctx, domain.Schedule{}); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("CreateSchedule with a function = %v", err)
	}
	if err := f.ReplaceSchedule(ctx, domain.Schedule{}, domain.Schedule{}); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("ReplaceSchedule with a function = %v", err)
	}
}

// The functions behind the activation records and the schedule runs get the
// arguments in the order of the interface, and what they return reaches the
// caller.
func TestFakePersistence_ActivationAndScheduleRunDelegation(t *testing.T) {
	ctx := context.Background()
	want := errors.New("boom")
	var recorded, saved, begun, ended, read string
	f := &FakePersistence{
		RecordActivationFn: func(_ context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
			recorded = strings.Join([]string{rec.Tenant, rec.ActivationID, strings.Join(logs, "+"), ttl.String()}, " ")
			return want
		},
		SaveActivationLogsFn: func(_ context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
			saved = strings.Join([]string{rec.Tenant, rec.ActivationID, strings.Join(logs, "+"), ttl.String()}, " ")
			return want
		},
		GetScheduleFn: func(_ context.Context, tenant, namespace, name string) (domain.Schedule, error) {
			read = strings.Join([]string{tenant, namespace, name}, " ")
			return domain.Schedule{Tenant: tenant, Namespace: namespace, Name: name, EverySeconds: 60}, nil
		},
		BeginScheduleRunFn: func(_ context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error) {
			begun = strings.Join([]string{tenant, namespace, name, holder, ttl.String()}, " ")
			return false, nil
		},
		EndScheduleRunFn: func(_ context.Context, tenant, namespace, name, holder string) error {
			ended = strings.Join([]string{tenant, namespace, name, holder}, " ")
			return want
		},
	}
	if err := f.RecordActivation(ctx, domain.Activation{Tenant: "t", ActivationID: "act"}, []string{"a", "b"}, time.Hour); !errors.Is(err, want) || recorded != "t act a+b 1h0m0s" {
		t.Fatalf("RecordActivation got %v with %q", err, recorded)
	}
	if err := f.SaveActivationLogs(ctx, domain.Activation{Tenant: "t", ActivationID: "act"}, []string{"a", "b"}, time.Hour); !errors.Is(err, want) || saved != "t act a+b 1h0m0s" {
		t.Fatalf("SaveActivationLogs got %v with %q", err, saved)
	}
	// Without a function of their own, activations recorded together are
	// recorded one by one.
	recorded = ""
	together := []domain.FinishedActivation{{Activation: domain.Activation{Tenant: "t", ActivationID: "two"}, Logs: []string{"c"}, TTL: time.Minute}}
	if err := f.RecordActivations(ctx, together); !errors.Is(err, want) || recorded != "t two c 1m0s" {
		t.Fatalf("RecordActivations got %v with %q", err, recorded)
	}
	if rec, err := f.GetSchedule(ctx, "t", "n", "s"); err != nil || rec.Name != "s" || rec.EverySeconds != 60 || read != "t n s" {
		t.Fatalf("GetSchedule got (%+v, %v) with %q", rec, err, read)
	}
	// Another holder runs the schedule: the function's false is not replaced
	// by the default.
	if began, err := f.BeginScheduleRun(ctx, "t", "n", "s", "holder", time.Minute); err != nil || began || begun != "t n s holder 1m0s" {
		t.Fatalf("BeginScheduleRun got (%v, %v) with %q", began, err, begun)
	}
	if err := f.EndScheduleRun(ctx, "t", "n", "s", "holder"); !errors.Is(err, want) || ended != "t n s holder" {
		t.Fatalf("EndScheduleRun got %v with %q", err, ended)
	}
}

// consumeMethods are the methods of FakeMessaging that block until their
// context ends when no function is set.
var consumeMethods = []string{"ConsumeInvocations", "ConsumePlatform", "ConsumeSchedules", "ConsumeTopic"}

// withContext makes invokeAllMethods call the Consume methods with ctx.
func withContext(ctx context.Context) map[string]func(paramIdx int, typ reflect.Type) (reflect.Value, bool) {
	overrides := map[string]func(paramIdx int, typ reflect.Type) (reflect.Value, bool){}
	for _, method := range consumeMethods {
		overrides[method] = func(paramIdx int, typ reflect.Type) (reflect.Value, bool) {
			if paramIdx == 0 && typ == contextType {
				return reflect.ValueOf(ctx), true
			}
			return reflect.Value{}, false
		}
	}
	return overrides
}

func TestFakeMessaging_DefaultBehavior(t *testing.T) {
	f := &FakeMessaging{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := f.Close(); err != nil {
		t.Fatalf("Close default returned error: %v", err)
	}
	if err := f.Publish(context.Background(), "topic", "tenant", "Type", map[string]any{"x": 1}); err != nil {
		t.Fatalf("Publish default returned error: %v", err)
	}
	if err := f.PublishDLQInvoke(context.Background(), "tenant", "", "req_1", map[string]any{"x": 1}); err != nil {
		t.Fatalf("PublishDLQInvoke default returned error: %v", err)
	}
	if err := f.PutSchedule(context.Background(), messaging.Schedule{Name: "s", Rule: "@hourly"}); err != nil {
		t.Fatalf("PutSchedule default returned error: %v", err)
	}
	if err := f.DeleteSchedule(context.Background(), "s"); err != nil {
		t.Fatalf("DeleteSchedule default returned error: %v", err)
	}
	if list, err := f.ListSchedules(context.Background()); err != nil || len(list) != 0 {
		t.Fatalf("ListSchedules default got (%v, %v), want no schedules", list, err)
	}

	if err := f.ConsumeInvocations(ctx, 1, nil); err != nil {
		t.Fatalf("ConsumeInvocations default returned error: %v", err)
	}
	if err := f.ConsumePlatform(ctx, "t", 1, nil); err != nil {
		t.Fatalf("ConsumePlatform default returned error: %v", err)
	}
	if err := f.ConsumeTopic(ctx, "t", "topic", 1, nil); err != nil {
		t.Fatalf("ConsumeTopic default returned error: %v", err)
	}
	if err := f.ConsumeSchedules(ctx, 1, nil); err != nil {
		t.Fatalf("ConsumeSchedules default returned error: %v", err)
	}

	// Exercise all default method branches.
	invokeAllMethods(t, f, withContext(ctx))
}

// A consumer of an empty queue waits: a Consume method without a function
// returns only when its context ends, and never calls the handler.
func TestFakeMessaging_ConsumeBlocksUntilTheContextEnds(t *testing.T) {
	f := &FakeMessaging{}
	handled := func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
		t.Error("a handler was called without a message")
		return messaging.Outcome{}, nil
	}
	for name, consume := range map[string]func(context.Context) error{
		"ConsumeTopic":    func(ctx context.Context) error { return f.ConsumeTopic(ctx, "tenant", "topic", 2, handled) },
		"ConsumePlatform": func(ctx context.Context) error { return f.ConsumePlatform(ctx, "topic", 2, handled) },
		"ConsumeInvocations": func(ctx context.Context) error {
			return f.ConsumeInvocations(ctx, 2, func(ctx context.Context, d messaging.Delivery, _ domain.InvocationRequest) (messaging.Outcome, error) {
				return handled(ctx, d)
			})
		},
		"ConsumeSchedules": func(ctx context.Context) error { return f.ConsumeSchedules(ctx, 2, handled) },
	} {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- consume(ctx) }()
		select {
		case err := <-done:
			cancel()
			t.Fatalf("%s returned %v while its context was alive", name, err)
		case <-time.After(50 * time.Millisecond):
		}
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s returned %v when its context ended", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not return when its context ended", name)
		}
	}
}

func TestFakeMessaging_FunctionDelegationForAllMethods(t *testing.T) {
	f := &FakeMessaging{}
	calls := setAllFunctionFields(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	invokeAllMethods(t, f, withContext(ctx))

	for field, count := range calls {
		if count == 0 {
			t.Fatalf("function field %s was not invoked", field)
		}
	}
}

func setAllFunctionFields(t *testing.T, target any) map[string]int {
	t.Helper()

	v := reflect.ValueOf(target)
	if v.Kind() != reflect.Pointer || v.Elem().Kind() != reflect.Struct {
		t.Fatalf("target must be pointer to struct, got %T", target)
	}
	s := v.Elem()
	st := s.Type()
	calls := make(map[string]int)

	for i := 0; i < s.NumField(); i++ {
		sf := st.Field(i)
		if !strings.HasSuffix(sf.Name, "Fn") {
			continue
		}
		fv := s.Field(i)
		if fv.Kind() != reflect.Func || !fv.CanSet() {
			continue
		}

		fieldName := sf.Name
		fnType := fv.Type()
		fv.Set(reflect.MakeFunc(fnType, func(args []reflect.Value) []reflect.Value {
			_ = args
			calls[fieldName]++
			out := make([]reflect.Value, fnType.NumOut())
			for j := 0; j < fnType.NumOut(); j++ {
				// Return sensible defaults for common primitive outputs.
				switch fnType.Out(j).Kind() {
				case reflect.Bool:
					out[j] = reflect.ValueOf(true)
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					out[j] = reflect.ValueOf(int64(1)).Convert(fnType.Out(j))
				default:
					out[j] = reflect.Zero(fnType.Out(j))
				}
			}
			return out
		}))
	}
	return calls
}

func invokeAllMethods(t *testing.T, target any, overrides map[string]func(paramIdx int, typ reflect.Type) (reflect.Value, bool)) {
	t.Helper()

	rv := reflect.ValueOf(target)
	rt := rv.Type()

	for i := 0; i < rt.NumMethod(); i++ {
		m := rt.Method(i)
		args := []reflect.Value{rv}

		for paramIdx := 0; paramIdx < m.Type.NumIn()-1; paramIdx++ {
			typ := m.Type.In(paramIdx + 1)
			if ov, ok := overrides[m.Name]; ok {
				if val, hit := ov(paramIdx, typ); hit {
					args = append(args, val)
					continue
				}
			}
			args = append(args, defaultArgValue(typ))
		}

		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("method %s panicked: %v", m.Name, r)
				}
			}()
			_ = m.Func.Call(args)
		}()
	}
}

func defaultArgValue(typ reflect.Type) reflect.Value {
	if typ == contextType {
		return reflect.ValueOf(context.Background())
	}
	if typ.Kind() == reflect.Func {
		return reflect.MakeFunc(typ, func([]reflect.Value) []reflect.Value {
			out := make([]reflect.Value, typ.NumOut())
			for i := 0; i < typ.NumOut(); i++ {
				out[i] = reflect.Zero(typ.Out(i))
			}
			return out
		})
	}
	if typ == reflect.TypeOf(time.Duration(0)) {
		return reflect.ValueOf(250 * time.Millisecond)
	}
	return reflect.Zero(typ)
}

// A function set on the fake decides what a consumer handles and sees what the
// handler answered, which is how the tests of the roles feed them messages.
func TestFakeMessagingConsumeFunctionsDriveTheHandler(t *testing.T) {
	want := errors.New("boom")
	delivery := messaging.Delivery{Envelope: messaging.Envelope{ID: "m1", Tenant: "t"}, Number: 2}
	var answered []messaging.Outcome
	feed := func(ctx context.Context, handler messaging.Handler) error {
		outcome, err := handler(ctx, delivery)
		answered = append(answered, outcome)
		return err
	}
	f := &FakeMessaging{
		ConsumeTopicFn:    func(ctx context.Context, _, _ string, h messaging.Handler) error { return feed(ctx, h) },
		ConsumePlatformFn: func(ctx context.Context, _ string, h messaging.Handler) error { return feed(ctx, h) },
		ConsumeSchedulesFn: func(ctx context.Context, h messaging.Handler) error {
			return feed(ctx, h)
		},
		ConsumeInvocationsFn: func(ctx context.Context, h messaging.InvocationHandler) error {
			return feed(ctx, func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				return h(ctx, d, domain.InvocationRequest{RequestID: "req_1"})
			})
		},
	}
	handler := func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		if d.ID != "m1" || d.Number != 2 {
			t.Errorf("delivery = %+v", d)
		}
		return messaging.Outcome{Failed: true, Reason: "no", RetryAfter: time.Second}, want
	}
	ctx := context.Background()
	for name, err := range map[string]error{
		"ConsumeTopic":     f.ConsumeTopic(ctx, "t", "topic", 1, handler),
		"ConsumePlatform":  f.ConsumePlatform(ctx, "topic", 1, handler),
		"ConsumeSchedules": f.ConsumeSchedules(ctx, 1, handler),
		"ConsumeInvocations": f.ConsumeInvocations(ctx, 1, func(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
			if req.RequestID != "req_1" {
				t.Errorf("invocation = %+v", req)
			}
			return handler(ctx, d)
		}),
	} {
		if !errors.Is(err, want) {
			t.Fatalf("%s error = %v, want %v", name, err, want)
		}
	}
	if len(answered) != 4 {
		t.Fatalf("%d outcomes reached the functions, want 4", len(answered))
	}
	for _, outcome := range answered {
		if !outcome.Failed || outcome.Reason != "no" || outcome.RetryAfter != time.Second {
			t.Fatalf("outcome = %+v", outcome)
		}
	}
}

// The schedule methods hand their arguments to the functions and return what
// those return.
func TestFakeMessagingScheduleFunctions(t *testing.T) {
	want := errors.New("boom")
	var put messaging.Schedule
	var deleted, dead string
	f := &FakeMessaging{
		PutScheduleFn:    func(_ context.Context, s messaging.Schedule) error { put = s; return want },
		DeleteScheduleFn: func(_ context.Context, name string) error { deleted = name; return want },
		ListSchedulesFn: func(context.Context) ([]messaging.Schedule, error) {
			return []messaging.Schedule{{Name: "a"}, {Name: "b", Paused: true}}, nil
		},
		PublishDLQInvokeFn: func(_ context.Context, tenant, topic, id string, body any) error {
			dead = strings.Join([]string{tenant, topic, id, body.(string)}, " ")
			return want
		},
	}
	ctx := context.Background()
	schedule := messaging.Schedule{Name: "s", Rule: "@every 30s", Timezone: "UTC", Tenant: "t", Body: 1}
	if err := f.PutSchedule(ctx, schedule); !errors.Is(err, want) || !reflect.DeepEqual(put, schedule) {
		t.Fatalf("PutSchedule got %v with %+v", err, put)
	}
	if err := f.DeleteSchedule(ctx, "s"); !errors.Is(err, want) || deleted != "s" {
		t.Fatalf("DeleteSchedule got %v with %q", err, deleted)
	}
	if list, err := f.ListSchedules(ctx); err != nil || len(list) != 2 || list[0].Name != "a" || !list[1].Paused {
		t.Fatalf("ListSchedules got (%+v, %v)", list, err)
	}
	if err := f.PublishDLQInvoke(ctx, "t", "cs.dlq.x", "req_1", "body"); !errors.Is(err, want) || dead != "t cs.dlq.x req_1 body" {
		t.Fatalf("PublishDLQInvoke got %v with %q", err, dead)
	}
}
