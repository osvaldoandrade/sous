//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// subscriptionRefresh is how often the invoker of refreshingSubscriptions
// reconciles its consumers with the stored subscriptions.
const subscriptionRefresh = time.Second

// refreshingSubscriptions has the invoker reconcile its subscription
// consumers every second instead of every ten, so that a change of a
// subscription shows within the time of a test.
func refreshingSubscriptions(in *installation, config string) string {
	const old = "    refresh_seconds: 10\n"
	if !strings.Contains(config, old) {
		in.t.Fatal("the configuration has no refresh of the subscriptions")
	}
	return strings.Replace(config, old, fmt.Sprintf("    refresh_seconds: %d\n", int(subscriptionRefresh/time.Second)), 1)
}

// publishing is a function that publishes {id} to topic through codeQ.
func publishing(topic string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  cs.codeq.publish(%q, { id: event.id });
  return { statusCode: 200, body: "sent" };
}`, topic)
}

// recording is a function that writes its name under prefix+id for each
// message it gets, and reads that back for {read: id}.
func recording(prefix, name string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q + event.read) || "") };
  cs.kv.set(%q + event.id, %q);
  return { statusCode: 200, body: ctx.trigger.type };
}`, prefix, prefix, name)
}

// invoke runs a function of the installation now and returns the body it
// answered.
func (in *installation) invoke(name string, event any) string {
	in.t.Helper()
	var got struct {
		Status string `json:"status"`
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": event}, &got)
	if got.Status != "success" {
		in.t.Fatalf("%s did not run: %+v", name, got)
	}
	return got.Result.Body
}

// subscriptionAnswer is what the routes of a subscription answer.
type subscriptionAnswer struct {
	Name  string `json:"name"`
	Topic string `json:"topic"`
	Ref   struct {
		Function string `json:"function"`
	} `json:"ref"`
	Enabled bool `json:"enabled"`
}

// A subscription follows what is done to it, on the real codeQ and CefasDB:
// a function publishes to a topic and the subscription runs another function
// for each message; pointed at a third function, the subscription runs that
// one; disabled, it runs nothing and the messages wait on the topic; enabled
// again, it runs the waiting message. The list pages through it, and the
// delete answers 204.
func TestASubscriptionFollowsItsChangesOnTheRealQueue(t *testing.T) {
	in := install(t, refreshingSubscriptions)
	suffix := fmt.Sprint(time.Now().UnixNano())
	topic, prefix := "e2e.sub"+suffix, "e2e:by:"+suffix+":"
	producer, first, second := "producer_"+suffix, "first_"+suffix, "second_"+suffix
	in.create(producer, publishing(topic))
	in.create(first, recording(prefix, "first"))
	in.create(second, recording(prefix, "second"))
	sub := "sub_" + suffix
	path := "/namespaces/default/subscriptions/" + sub
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": sub, "topic": topic, "ref": map[string]any{"function": first, "alias": "prod"},
	}, nil)

	// send has the producer publish a message; handledBy waits for a
	// function to have run for it and says which.
	send := func(id string) {
		if body := in.invoke(producer, map[string]any{"id": id}); body != "sent" {
			t.Fatalf("the producer answered %q", body)
		}
	}
	readBy := func(id string) string { return in.invoke(first, map[string]any{"read": id}) }
	handledBy := func(id string) string {
		var by string
		in.eventually("a function ran for message "+id, func() error {
			if by = readBy(id); by == "" {
				return fmt.Errorf("no function ran for %s", id)
			}
			return nil
		})
		return by
	}

	send("m1")
	if by := handledBy("m1"); by != "first" {
		t.Fatalf("the message was handled by %s, want first", by)
	}

	// Pointed at the third function, the subscription runs it from the
	// invoker's next refresh on. A message sent before that may still reach
	// the old one; from the first the new one handles, every message does.
	var updated subscriptionAnswer
	in.api(http.StatusOK, http.MethodPut, path, map[string]any{"topic": topic, "ref": map[string]any{"function": second, "alias": "prod"}}, &updated)
	if updated.Ref.Function != second || !updated.Enabled || updated.Topic != topic {
		t.Fatalf("the update answered %+v", updated)
	}
	deadline := time.Now().Add(30 * time.Second)
	for i := 0; ; i++ {
		id := fmt.Sprintf("u%d", i)
		send(id)
		if handledBy(id) == "second" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("after 30s the subscription still runs the function it was moved away from")
		}
	}
	for i := range 3 {
		id := fmt.Sprintf("after%d", i)
		send(id)
		if by := handledBy(id); by != "second" {
			t.Fatalf("message %s after the move was handled by %s", id, by)
		}
	}

	// Disabled, the subscription runs nothing once the invoker stopped its
	// consumer; the message waits on the topic.
	var disabled subscriptionAnswer
	in.api(http.StatusOK, http.MethodPost, path+":disable", nil, &disabled)
	if disabled.Enabled {
		t.Fatalf(":disable answered %+v", disabled)
	}
	// The refresh, and the claim that the consumer waits for (two seconds).
	time.Sleep(3*subscriptionRefresh + 2*time.Second)
	send("held")
	time.Sleep(5 * time.Second)
	if by := readBy("held"); by != "" {
		t.Fatalf("the disabled subscription ran %s for a message", by)
	}

	// Enabled again, it runs the message that waited.
	var enabled subscriptionAnswer
	in.api(http.StatusOK, http.MethodPost, path+":enable", nil, &enabled)
	if !enabled.Enabled || enabled.Ref.Function != second {
		t.Fatalf(":enable answered %+v", enabled)
	}
	if by := handledBy("held"); by != "second" {
		t.Fatalf("the message that waited was handled by %s, want second", by)
	}

	// The list pages through the namespace and finds the subscription as
	// it is now.
	var found subscriptionAnswer
	cursor := ""
	for pages := 0; found.Name == ""; pages++ {
		var page struct {
			Items      []subscriptionAnswer `json:"items"`
			NextCursor string               `json:"next_cursor"`
		}
		in.api(http.StatusOK, http.MethodGet, "/namespaces/default/subscriptions?limit=1&cursor="+cursor, nil, &page)
		if len(page.Items) > 1 {
			t.Fatalf("a page of one holds %d", len(page.Items))
		}
		for _, item := range page.Items {
			if item.Name == sub {
				found = item
			}
		}
		if page.NextCursor == "" || pages > 1000 {
			break
		}
		cursor = page.NextCursor
	}
	if found.Ref.Function != second || !found.Enabled {
		t.Fatalf("the list holds %+v", found)
	}

	in.api(http.StatusNoContent, http.MethodDelete, path, nil, nil)
	in.api(http.StatusNotFound, http.MethodGet, path, nil, nil)
}
