package publish

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// decoded is a configuration's capabilities as the API decodes them from a
// request: lists of any and numbers that are float64.
func decoded(t *testing.T, raw string) map[string]any {
	t.Helper()
	var caps map[string]any
	if err := json.Unmarshal([]byte(raw), &caps); err != nil {
		t.Fatal(err)
	}
	return caps
}

// The capabilities of validManifest in the shape of a configuration.
const manifestCapabilities = `{"kv":{"prefixes":["ctr:"],"ops":["get"]},"codeq":{"publish_topics":["jobs.*"]},` +
	`"http":{"allow_hosts":["example.com"],"timeout_ms":1000}}`

// The runtimes apply the capabilities of the manifest in the bundle, which
// the signature covers through the bundle's digest, and no others. A publish
// whose configuration names other capabilities is refused for that field,
// before anything is verified or stored: the version would say what does not
// apply.
func TestPublishRefusesCapabilitiesThatAreNotTheManifests(t *testing.T) {
	for name, caps := range map[string]string{
		"another prefix":         `{"kv":{"prefixes":["other:"],"ops":["get"]},"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["example.com"],"timeout_ms":1000}}`,
		"one more operation":     `{"kv":{"prefixes":["ctr:"],"ops":["get","set"]},"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["example.com"],"timeout_ms":1000}}`,
		"a part left out":        `{"kv":{"prefixes":["ctr:"],"ops":["get"]},"http":{"allow_hosts":["example.com"],"timeout_ms":1000}}`,
		"the manifest's shape":   `{"kv":{"prefixes":["ctr:"],"ops":["get"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["example.com"],"timeoutMs":1000}}`,
		"functions it may call":  `{"kv":{"prefixes":["ctr:"],"ops":["get"]},"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["example.com"],"timeout_ms":1000},"invoke":{"functions":["notify"]}}`,
		"no capabilities at all": `{}`,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, validManifest, code), resolver{})
			_, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: domain.VersionConfig{Capabilities: decoded(t, caps)}})
			var csErr *cserrors.CSError
			if !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed || len(csErr.Details) != 1 || csErr.Details[0].Field != "config.capabilities" {
				t.Fatalf("Publish = %#v, want CS_VALIDATION_FAILED for config.capabilities", err)
			}
			if len(h.sigs.verified)+len(h.store.reserved)+len(h.store.published) != 0 {
				t.Fatalf("a refused publish went on: verified %v, reserved %v, published %d", h.sigs.verified, h.store.reserved, len(h.store.published))
			}
		})
	}
}

// A publish that names the manifest's capabilities, as the SDKs send them,
// and one that leaves them out make the same version: it is stored and
// signed with the capabilities of the manifest, and the digest a signer
// computed over those it sent is the digest of the stored configuration.
func TestPublishStoresTheCapabilitiesOfTheManifest(t *testing.T) {
	want := domain.VersionConfig{}.WithManifestDefaults(mustManifest(t)).Capabilities
	for name, caps := range map[string]map[string]any{
		"left out":           nil,
		"named as decoded":   decoded(t, manifestCapabilities),
		"named in Go values": want,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, validManifest, code), resolver{})
			asked := domain.VersionConfig{TimeoutMS: 500, Capabilities: caps}
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: asked}); err != nil {
				t.Fatal(err)
			}
			stored, signed := h.store.published[0].Version.Config, h.sigs.verified[0].Config
			if !reflect.DeepEqual(stored.Capabilities, want) || !reflect.DeepEqual(signed.Capabilities, want) {
				t.Fatalf("stored capabilities %#v, signed %#v, want %#v", stored.Capabilities, signed.Capabilities, want)
			}
			if caps == nil {
				return
			}
			sent := stored
			sent.Capabilities = caps
			ours, errOurs := signing.ConfigDigest(sent)
			theirs, errTheirs := signing.ConfigDigest(stored)
			if errOurs != nil || errTheirs != nil || ours != theirs {
				t.Fatalf("the digest of what was sent %x (%v) is not that of what is stored %x (%v)", ours, errOurs, theirs, errTheirs)
			}
		})
	}
}

func mustManifest(t *testing.T) domain.Manifest {
	t.Helper()
	m, err := domain.ParseManifest([]byte(validManifest))
	if err != nil {
		t.Fatal(err)
	}
	return m
}
