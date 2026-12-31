# Enabled Services: ledgerDB Audit

Sous records every successful change made through the control plane: a function created, a version published, an alias moved, a schedule changed, a signing key rotated. Each audit event says who made the change, when, in which tenant and to what.

An event goes to two places:

| Place | Purpose | How long it stays |
| --- | --- | --- |
| The **sink** you choose: standard output, a codeQ topic or a webhook | Long-term record | As long as you keep it there |
| The **history** in CefasDB | Recent changes, for a first look at an incident | 7 days by default |

ledgerDB is the name of this event stream. There is no ledgerDB service to install.

## See recent changes

```bash
cs audit list --since 24h --action function.publish
```

The command lists the changes of your tenant, newest first. `--actor` selects one principal and `--limit` sets how many changes to print. You need the action `cs:audit:read` (see [Tikti IAM](Enabled-Services-Tikti-IAM#authorization)).

The same history is at `GET /v1/tenants/{tenant}/audit`:

| Parameter | Meaning |
| --- | --- |
| `since` | Only events at or after this time, in Unix milliseconds |
| `actor` | Only events of this principal |
| `action` | Only events of this action, such as `function.publish` |
| `limit` | Events per page: 1 to 500, default 100 |
| `cursor` | The `next_cursor` of the previous page |

A page can have fewer events than `limit` and still have a `next_cursor`, because each page examines at most `plugins.audit.history_limit` stored events (default 1000). Follow the cursor until it is empty. [REST API](Developers-REST-API) has the full contract.

## Choose a sink

Set the sink in the server's configuration:

| Sink | Use it when |
| --- | --- |
| `stdout` (default) | You already collect the logs of your containers |
| `codeq` | You want to consume events from a queue, with one topic per tenant |
| `webhook` | Your SIEM or archive accepts events over HTTP |

### stdout

```yaml
plugins:
  audit:
    sink: stdout
```

The process with the `control` role writes each event as one line of JSON on its standard output. A log shipper can forward the lines. All tenants share the stream, and each line has its `tenant`.

### codeq

```yaml
plugins:
  audit:
    sink: codeq
    topic_prefix: cs.audit
```

Each event goes to the codeQ topic `<topic_prefix>.<tenant>`. It is the `body` of a Sous message envelope of type `AuditEvent`. See [codeQ Topics](Event-Sources-codeQ-Topics) for the envelope.

- **Access.** The topics are on the installation's own queues, so tenants cannot read them. The installation's credential opens all of them: keep it with the operator.
- **One consumer.** codeQ gives each event to one consumer. To feed several systems, run one consumer that copies the events.
- **Not an archive.** codeQ keeps an event until it is consumed, and for 24 hours after that by default. Without a consumer, the topic keeps growing.

### webhook

```yaml
plugins:
  audit:
    sink: webhook
    webhook_url: "https://siem.example.com/sous/audit"
    hmac_secret: "<shared-secret>"
```

Sous sends each event as a `POST` with a JSON body. All tenants use the same URL. The server does not start without `webhook_url`. A request that takes more than five seconds, or a response other than 2xx, counts as a failure.

`hmac_secret` signs the requests. Sous uses the value as written and does not expand variables in it, so protect the configuration file.

> **Warning:** With an empty `hmac_secret`, requests have no signature, and the receiver cannot tell Sous's events from forged ones.

## Verify the webhook's signature

The header `X-CS-Audit-Signature` is the HMAC-SHA256 of the request body with the shared secret, in hexadecimal. It covers the exact bytes of the body and no headers.

In the receiver:

1. Read the raw body before you parse the JSON.
2. Compute the HMAC of those bytes with your copy of the secret.
3. Compare it with the header, using a constant-time comparison.

```go
func receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read the body", http.StatusBadRequest)
		return
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	want := hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(r.Header.Get("X-CS-Audit-Signature"))) {
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	// store the event in body
	w.WriteHeader(http.StatusNoContent)
}
```

To rotate the secret, have the receiver accept both the old and the new secret, change `hmac_secret`, restart the control plane, and then remove the old one. Sous signs with one secret only and does not resend an event that the receiver rejects.

## The event

```json
{
  "schema_version": "1",
  "event_id": "evt_0b0f5a52-6d0c-4d0e-9f5e-2f6f3a1c9b7d",
  "ts": "2026-05-19T14:23:11.482Z",
  "tenant": "t_acme",
  "actor": "user:alice@acme.example",
  "action": "function.publish",
  "resource": "fn://t_acme/payments/reconcile@v7",
  "outcome": "success",
  "request_id": "req_abc123",
  "detail": {
    "alias": "prod",
    "draft_id": "drf_5b8e0c1f7a6d4e2b9c3f1a0d8e7b6c5a",
    "sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
  }
}
```

| Field | Meaning |
| --- | --- |
| `schema_version` | `1`. It changes only when the format changes in an incompatible way. New fields can appear without a new version. |
| `event_id` | Identifies the event. Use it to discard duplicates. |
| `ts` | When the event was recorded, in UTC. |
| `tenant` | The tenant that was changed. |
| `actor` | The `sub` of the principal that made the change. |
| `action` | What was done. See [Actions](#actions). |
| `resource` | What was changed, as a URN. |
| `outcome` | `success`. The format also defines `denied` and `error`, but Sous does not emit them: requests that are refused or fail leave no event. |
| `request_id` | The request's `X-Request-Id`, which is also in the request's logs. |
| `detail` | More about the change. It never has secrets or code. Left out when there is nothing to add. |

## Actions

| Action | Resource | `detail` |
| --- | --- | --- |
| `function.create` | `fn://{tenant}/{namespace}/{name}` | `runtime` |
| `function.delete` | `fn://{tenant}/{namespace}/{name}` | What was removed or changed with the function, when there was anything: the names in `schedules`, `subscriptions` and `worker_bindings` |
| `function.draft.upload` | `fn://{tenant}/{namespace}/{name}/draft/{draft_id}` | `sha256`, `size_bytes` |
| `function.publish` | `fn://{tenant}/{namespace}/{name}@v{version}` | `sha256`, `draft_id`, and `alias`, which is empty when the publish moved none |
| `function.alias.set` | `fn://{tenant}/{namespace}/{name}/alias/{alias}` | `version` |
| `function.alias.delete` | `fn://{tenant}/{namespace}/{name}/alias/{alias}` | None |
| `schedule.create`, `schedule.update` | `schedule://{tenant}/{namespace}/{name}` | `every_seconds` (0 for a cron schedule), `overlap_policy` (`skip`, `queue` or `parallel`) |
| `schedule.delete` | `schedule://{tenant}/{namespace}/{name}` | None |
| `cadence.worker.create`, `cadence.worker.update` | `cadence://{tenant}/{namespace}/{name}` | `domain`, `tasklist`, `kind` |
| `cadence.worker.delete` | `cadence://{tenant}/{namespace}/{name}` | None |
| `subscription.create`, `subscription.update` | `subscription://{tenant}/{namespace}/{name}` | `topic`, `function`, `mode` (`ordered` or `unordered`). An update that changed the topic also has `previous_topic` |
| `subscription.enable`, `subscription.disable` | `subscription://{tenant}/{namespace}/{name}` | `topic` |
| `subscription.delete` | `subscription://{tenant}/{namespace}/{name}` | None |
| `tenant.signing_key.rotate` | `tenant://{tenant}/signing-keys/{kid}` | `kid`, `algorithm` |
| `tenant.signing_key.revoke` | `tenant://{tenant}/signing-keys/{kid}` | `kid`, `revoked_at_ms` |
| `egress.policy.write` | `egress://{tenant}` | `default_deny`, and the number of entries in `allowed_hosts`, `allowed_cidrs` and `denied_hosts` |

An update has the values after the change.

These leave no event:

- **A request that changes nothing:** creating a function that exists, repeating a publish, enabling an enabled subscription, or revoking a revoked key.
- **A trigger removed with its function.** It is listed in the `function.delete` event.
- **A draft that expires.** Drafts end after `cs_control.limits.draft_ttl_seconds`.
- **Reading a secret.** Vault's own audit device records these reads. See [Vault Secrets](Enabled-Services-Vault-Secrets#audit).
- **Invoking a function.** Each run has its activation instead.

## Reliability

Sous stores the change first and then records the event. An event therefore never describes a change that did not happen, but a change can lack its event:

- **The sink fails.** The change stays and the request succeeds. The control plane logs `audit sink "<name>" emit failed`. It does not retry, and the event is only in the history.
- **The history write fails.** The control plane logs `audit history write failed`, and the request succeeds.
- **The process stops** between the two steps. The event is lost.

The request waits for the sink, so a slow sink slows down changes.

## Retention

The history keeps each event for `cs_control.limits.activation_ttl_seconds`, 7 days by default. Use it to investigate, not as a compliance archive. Set long-term retention where the sink delivers:

| Sink | Where retention is set, and where you search |
| --- | --- |
| `stdout` | Your log system |
| `codeq` | The store that your consumer writes to. Do not read the topic to search it: that takes events away from the consumer |
| `webhook` | The receiver |

[Configuration Reference](Operators-Configuration-Reference) lists the settings of `plugins.audit`.

## Separate the tenants

- The history endpoint returns only the events of the tenant in the URL, and refuses a principal of another tenant.
- The `codeq` sink keeps one topic per tenant.
- The `stdout` and `webhook` sinks mix all tenants. Use the `tenant` field to separate them and to control access in your SIEM.

## Compliance

An independent record of who changed what, and when, supports audits such as SOC 2 and ISO 27001. Sous emits the events. Protection against later changes to them depends on the store you send them to, so choose one that is append-only if you need tamper evidence.

If the events cross a trust boundary, such as a SIEM run by another team or a vendor, use the `webhook` sink with a secret. The signature lets the receiver check that Sous sent the event. [Security](Operators-Security) describes the other controls.

## Troubleshooting

There is no metric for the sink. Alert on the log lines below, from the service `cs-control`.

| Symptom | Cause | Fix |
| --- | --- | --- |
| `audit sink "<name>" emit failed` appears repeatedly | The webhook is unreachable or rejects the requests, or codeQ is unavailable | Check the receiver or codeQ. For signature errors, check that both sides have the same secret. Meanwhile, read recent events with `cs audit list` |
| `audit history write failed` | CefasDB did not accept the write | Check [CefasDB](Enabled-Services-CefasDB) |
| The history and the sink disagree | The history expires, or one of the two writes failed | Use the sink's store as the record. For an event the sink missed, use the history before it expires |
| The server does not start and logs `audit sink webhook: webhook_url is required` | The sink is `webhook` and has no URL | Set `plugins.audit.webhook_url` |

## Add a sink

A sink implements `audit.Sink` in `internal/audit/sink.go`:

```go
type Sink interface {
	Emit(ctx context.Context, event Event) error
	Name() string
	Close() error
}
```

- `Emit` must be safe for concurrent use. The request that made the change waits for it.
- `Name` returns a short lowercase name, which appears in the logs.
- `Close` must be safe to call more than once.

Then build it in `audit.NewSinkFromConfig` (`internal/audit/config.go`) and add its settings under `plugins.audit`.

## Next steps

- [Administrative Operations](Operators-Administrative-Operations): switch from one sink to another.
- [Observability](Operators-Observability): the logs and metrics of the control plane.
- [Tikti IAM](Enabled-Services-Tikti-IAM): give someone access to the history.
