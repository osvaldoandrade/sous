# Reference: Schemas

This page consolidates the JSON schemas Sous uses for persisted records and on-the-wire messages. The function manifest has a JSON Schema file, `spec/cs.function.script.v1.json`, which this page transcribes verbatim and whose test keeps it true to the validator of the control plane. The requests and answers of the HTTP API are described by the OpenAPI document `api/openapi/openapi.yaml` and by the Go types of package `api`, which tests keep equal (see [REST API](Developers-REST-API)). The other shapes are Go structs in `internal/domain`, and this page documents the JSON each produces with `encoding/json`. All schemas target JSON Schema draft 2020-12. When a field is appended to a schema, the change is additive — existing producers and consumers round-trip the new schema unchanged.

## 1. Function manifest

The function manifest (`manifest.json` inside the bundle) declares the runtime, entry, handler, limits, and capabilities a function needs at activation time. The control plane validates the manifest at draft upload and again at publish, refusing any value outside the schema. Capability fields are the operative authorisation surface — the runtime enforces them at invoke time. Consumers: [Functions: lifecycle](Programming-Model-Functions#lifecycle-draft-version-alias), [JavaScript](Creating-Functions-JavaScript), [Security](Operators-Security).

Source: `spec/cs.function.script.v1.json`.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.function.script.v1",
  "title": "manifest.json of a Sous function",
  "description": "The manifest a function's bundle carries. The control plane validates it at publish with Manifest.Validate (internal/domain/manifest.go), and spec/spec_test.go keeps this schema in step with it. Fields the control plane does not know are ignored, so the schema allows them.",
  "type": "object",
  "required": ["schema", "entry", "handler", "limits", "capabilities"],
  "properties": {
    "schema": { "const": "cs.function.script.v1" },
    "name": {
      "type": "string",
      "description": "The name of the function. The scaffolds of cs fn init write it, and a deploy that is given no name, of cs fn deploy or of an SDK, takes it before the name of the directory; the control plane does not read it."
    },
    "runtime": {
      "enum": ["", "cs-js", "cs-python", "cs-wasm"],
      "description": "The runtime. cs-js when absent or empty."
    },
    "runtimeVersion": {
      "type": "string",
      "pattern": "^$|^[A-Za-z][A-Za-z0-9._@:+-]{0,63}$",
      "description": "A pin of the version of the runtime, such as node20-goja, python3.12 or wasm32. The latest installed one when absent or empty."
    },
    "entry": { "type": "string", "pattern": "^[a-zA-Z0-9._/-]+$" },
    "handler": { "const": "default" },
    "limits": {
      "type": "object",
      "required": ["timeoutMs", "memoryMb", "maxConcurrency"],
      "properties": {
        "timeoutMs": { "type": "integer", "minimum": 1, "maximum": 900000 },
        "memoryMb": { "type": "integer", "minimum": 16, "maximum": 4096 },
        "maxConcurrency": { "type": "integer", "minimum": 1, "maximum": 100 }
      }
    },
    "capabilities": {
      "type": "object",
      "required": ["kv", "codeq", "http"],
      "properties": {
        "kv": {
          "type": "object",
          "required": ["prefixes", "ops"],
          "properties": {
            "prefixes": {
              "type": "array",
              "items": { "type": "string", "minLength": 1, "maxLength": 256 },
              "maxItems": 64
            },
            "ops": {
              "type": "array",
              "items": { "enum": ["get", "set", "del", "incr", "setIf"] },
              "maxItems": 5
            }
          }
        },
        "codeq": {
          "type": "object",
          "required": ["publishTopics"],
          "properties": {
            "publishTopics": {
              "type": "array",
              "items": {
                "type": "string",
                "minLength": 1,
                "maxLength": 256,
                "not": { "pattern": "^cs\\." },
                "description": "Topics that start with cs. are the platform's."
              },
              "maxItems": 64
            }
          }
        },
        "http": {
          "type": "object",
          "required": ["allowHosts", "timeoutMs"],
          "properties": {
            "allowHosts": {
              "type": "array",
              "items": { "type": "string", "minLength": 1, "maxLength": 253 },
              "maxItems": 128
            },
            "timeoutMs": { "type": "integer", "minimum": 1, "maximum": 30000 }
          }
        },
        "invoke": {
          "type": "object",
          "description": "The functions of the tenant the function may call with cs.invoke, any alias or version of them. Without it the function may call none.",
          "required": ["functions"],
          "properties": {
            "functions": {
              "type": "array",
              "items": {
                "type": "string",
                "pattern": "^([a-z][a-z0-9_-]{2,63}/)?[a-z][a-z0-9_-]{2,63}$",
                "description": "A function of the namespace the caller runs in, or namespace/function."
              },
              "maxItems": 64
            }
          }
        },
        "cadence": {
          "type": "object",
          "description": "The Cadence domains whose workflows the function may start, signal, query, cancel, terminate, describe and read the results of, with cs.cadence.startWorkflow and the calls beside it. Each must be a domain of the tenant, which an operator gives it in cs_cadence_poller.tenant_domains: the control plane refuses a publish that names another with CS_AUTHZ_DENIED, and the invoker refuses a call to another with CS_RUNTIME_CAPABILITY_DENIED. Without it the function may use none.",
          "required": ["domains"],
          "properties": {
            "domains": {
              "type": "array",
              "items": { "type": "string", "minLength": 1, "maxLength": 256, "pattern": "\\S" },
              "maxItems": 64
            }
          }
        }
      }
    },
    "imports": {
      "type": "object",
      "description": "The JavaScript dependencies frozen into the bundle at publish, by bare specifier.",
      "maxProperties": 128,
      "propertyNames": { "minLength": 1, "maxLength": 256, "pattern": "\\S" },
      "additionalProperties": {
        "type": "object",
        "properties": {
          "url": { "type": "string", "description": "An http(s) URL on an allowed mirror." },
          "path": { "type": "string", "description": "A file of the bundle." },
          "integrity": {
            "type": "string",
            "pattern": "^$|^sha(256|384)-",
            "description": "A Subresource Integrity hash. The control plane fills it in when absent."
          }
        },
        "oneOf": [
          { "required": ["url"], "properties": { "url": { "pattern": "\\S" } } },
          { "required": ["path"], "properties": { "path": { "pattern": "\\S" } } }
        ]
      }
    },
    "cadence": {
      "type": "object",
      "properties": {
        "kind": {
          "type": "string",
          "description": "workflow for a Cadence workflow, whose code is checked for calls that break replay; activity, the default, otherwise."
        }
      }
    },
    "durability": {
      "enum": ["", "sync", "async"],
      "description": "When the activation of a call whose caller waits is written. sync, the default when absent or empty, writes it before the call is answered. async writes it after, with others in one write, so a read right after the answer may not find it yet. Calls with an Idempotency-Key, Cadence activities and queued work are written before the answer either way. A publish whose configuration names no durability takes this one."
    },
    "sampling": {
      "type": "object",
      "description": "Which activations of the function are kept in full when their trigger carries no policy of its own. Absent keeps every one. The record of a call with an Idempotency-Key, of a Cadence activity, of an asynchronous API call and of queued work that may be retried is kept in full whatever it says. A publish whose configuration names no sampling takes this one.",
      "properties": {
        "mode": {
          "enum": ["", "always", "head", "tail", "probabilistic"],
          "description": "always, the default when absent or empty, keeps every activation; head keeps the first headPerMinute of a function a minute and does not record the others; tail records every one and keeps the result and the log of those that failed (tailOnError) or ran at least tailOnSlowMs; probabilistic keeps the share probability of them, chosen by their activation IDs."
        },
        "headPerMinute": { "type": "integer", "description": "For head, at least 1." },
        "tailOnError": { "type": "boolean", "description": "For tail." },
        "tailOnSlowMs": { "type": "integer", "description": "For tail, in milliseconds." },
        "probability": { "type": "number", "description": "For probabilistic, from 0 to 1." }
      },
      "oneOf": [
        { "properties": { "mode": { "enum": ["", "always"] } } },
        { "required": ["mode", "headPerMinute"], "properties": { "mode": { "const": "head" }, "headPerMinute": { "minimum": 1 } } },
        {
          "required": ["mode"],
          "properties": { "mode": { "const": "tail" } },
          "oneOf": [
            { "required": ["tailOnError"], "properties": { "tailOnError": { "const": true } } },
            {
              "required": ["tailOnSlowMs"],
              "properties": { "tailOnSlowMs": { "minimum": 1 } },
              "not": { "required": ["tailOnError"], "properties": { "tailOnError": { "const": true } } }
            }
          ]
        },
        { "required": ["mode"], "properties": { "mode": { "const": "probabilistic" }, "probability": { "minimum": 0, "maximum": 1 } } }
      ]
    },
    "logs": {
      "enum": ["", "end", "live"],
      "description": "When the lines the function logs are written. end, the default when absent or empty, writes the log whole with the final state of the activation, so it reads as empty while the function runs. live also writes the lines while the function runs, every 64 lines or half a second, so that a reader that follows the log sees them as they come; the log is written whole at the end all the same, and is kept whenever the activation is recorded. A publish whose configuration names no logs takes these."
    }
  }
}
```

The schema has every field of the Go struct that backs the manifest, `Manifest` in `internal/domain/manifest.go`, including the optional `runtimeVersion` (an adapter pin such as `cs-js@1` or `python3.12`), `capabilities.invoke` (the functions of the tenant the function may call, see [Calling another function](Programming-Model-Functions#calling-another-function)), `capabilities.cadence` (the Cadence domains of the tenant whose workflows the function may start and talk to, see [Workflow Clients](Programming-Model-Workflow-Clients)), `imports` (the dependencies frozen into the bundle), `cadence` (whose `kind` `workflow` turns on the determinism check), `durability` (when the activation of a call whose caller waits is written; see [Functions](Programming-Model-Functions#durability-of-activations)), `logs` (whether the lines of the log are also written while the function runs; see [Functions](Programming-Model-Functions#live-logs)) and `sampling` (which activations are kept in full; see [Observability](Operators-Observability#activation-sampling)), plus `name`, which the scaffolds of `cs fn init` write and the control plane does not read. Fields the control plane does not know are ignored, so the schema allows them. `spec/spec_test.go` validates the manifests of `examples/` and of the scaffolds against the schema, and checks that the schema and `Manifest.Validate` accept and refuse the same variants of them.

## 2. InvocationRequest

Every invocation is described by an `InvocationRequest`. The schema is the contract between whatever starts an invocation and the invoker, which is its sole consumer. For a caller that waits, the HTTP gateway, the control plane (a synchronous `:invoke`), and the Cadence poller build the request and hand it straight to an invoker: a function call when the `invoker` role is in the same process, `POST /internal/v1/invoke` on the invoker's listener otherwise. For an API call in async mode the control plane puts the request on the topic `cs.invoke`. For a tick of a schedule and a message of a subscription the invoker builds the request itself, from the tick or the message it took from codeQ, and for a call of `cs.invoke` from the function that made it. Consumers: [HTTP](Event-Sources-HTTP), [Schedule](Event-Sources-Schedule), [Cadence Activities](Event-Sources-Cadence-Activities), [codeQ Topics](Event-Sources-codeQ-Topics).

Source: `InvocationRequest` in `internal/domain/invocation.go` (no separate JSON file; the schema below is the transcribed contract).

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.invoke.v1",
  "type": "object",
  "required": [
    "activation_id",
    "request_id",
    "tenant",
    "namespace",
    "ref",
    "trigger",
    "principal",
    "deadline_ms",
    "event"
  ],
  "properties": {
    "activation_id": { "type": "string", "format": "uuid" },
    "request_id": { "type": "string", "minLength": 8, "maxLength": 64 },
    "tenant": { "type": "string", "minLength": 3, "maxLength": 64 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "ref": {
      "type": "object",
      "required": ["function"],
      "properties": {
        "function": { "type": "string", "minLength": 1, "maxLength": 64 },
        "alias": { "type": "string", "minLength": 1, "maxLength": 32 },
        "version": { "type": "integer", "minimum": 1 }
      },
      "additionalProperties": false
    },
    "trigger": {
      "type": "object",
      "required": ["type", "source"],
      "properties": {
        "type": { "enum": ["http", "schedule", "cadence", "api", "subscription", "invoke"] },
        "source": { "type": "object" }
      },
      "additionalProperties": false
    },
    "principal": {
      "type": "object",
      "required": ["sub", "roles"],
      "properties": {
        "sub": { "type": "string", "minLength": 1, "maxLength": 256 },
        "roles": {
          "type": "array",
          "items": { "type": "string", "minLength": 1, "maxLength": 256 },
          "maxItems": 256
        }
      },
      "additionalProperties": false
    },
    "deadline_ms": { "type": "integer", "minimum": 1 },
    "event": {},
    "keyed": {
      "type": "boolean",
      "description": "The caller named the activation, as a call with an Idempotency-Key does, and may call again under that name: the activation is recorded before the answer whatever the durability of the function."
    }
  },
  "additionalProperties": false
}
```

The `event` field is intentionally open: each trigger type fills it with the input the user code will see (the HTTP request, the schedule payload, the message of a subscription, the Cadence activity input). The runtime decodes `event` through the per-binding codec when the trigger is Cadence.

The `trigger.source` object says where the invocation came from, and the function reads it as `ctx.trigger.source`. Its keys depend on the trigger type:

| `trigger.type` | Keys of `trigger.source` |
|----------------|--------------------------|
| `http` | `path`, `traceparent`, and `parent_activation_id` when the request carried `X-CS-Parent-Activation` |
| `api` | `path`, `mode` (`sync` or `async`) |
| `schedule` | `schedule_name`, `tick_id` |
| `subscription` | `binding`, `topic`, `envelope_id`, `delivery` |
| `cadence` | `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `attempt` |
| `invoke` | `parent_activation_id`, the activation of the function that called this one with `cs.invoke`; `root_activation_id`, the root of its tree; `depth`, how many `cs.invoke` calls lead from that root to this activation |

Work that came from a queue (an API call in async mode, a tick, a message) also carries `attempt`, the number of the attempt, and from the second attempt on `retry_of`, the activation ID of the first attempt. See [Retries and dead letters](Managing-Functions-Retries).

## 3. InvocationResult

After user code runs (or the activation times out), the invoker returns an `InvocationResult`. A caller that waits (the HTTP gateway, the control plane for a synchronous `:invoke`, the Cadence poller) receives it as the answer of its direct call, after the activation was recorded. For work that came from a queue the invoker submits it to codeQ as the result of the task, where whoever created the task reads it. There is no results topic and no stored result that a caller polls for: `cs.results.v1` is only the name of the schema. Consumers: [HTTP](Event-Sources-HTTP), [codeQ Topics](Event-Sources-codeQ-Topics), [Observability](Operators-Observability).

Source: `InvocationResult` in `internal/domain/invocation.go` (no separate JSON file; the schema below is the transcribed contract). The control plane answers a synchronous `:invoke` with the `InvokeResult` of the OpenAPI document (`api.InvokeResult`), which carries `activation_id`, `status`, `duration_ms`, `result` and `error`, the last two `null` when absent.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.results.v1",
  "type": "object",
  "required": ["activation_id", "request_id", "status", "duration_ms"],
  "properties": {
    "activation_id": { "type": "string", "format": "uuid" },
    "request_id": { "type": "string", "minLength": 8, "maxLength": 64 },
    "status": { "enum": ["success", "error", "timeout"] },
    "duration_ms": { "type": "integer", "minimum": 0 },
    "result": {
      "type": "object",
      "properties": {
        "statusCode": { "type": "integer", "minimum": 100, "maximum": 599 },
        "headers": { "type": "object", "additionalProperties": { "type": "string" } },
        "body": { "type": "string" },
        "isBase64Encoded": { "type": "boolean" }
      },
      "additionalProperties": false
    },
    "error": {
      "type": "object",
      "properties": {
        "type": { "type": "string", "minLength": 1, "maxLength": 128 },
        "message": { "type": "string", "maxLength": 65536 },
        "stack": { "type": "string", "maxLength": 8192 },
        "code": { "type": "string", "pattern": "^[A-Za-z][A-Za-z0-9_.-]{0,63}$" },
        "retryable": { "type": "boolean" }
      },
      "additionalProperties": false
    }
  },
  "additionalProperties": false
}
```

The `result` and `error` fields are mutually exclusive: a `success` status carries `result`, an `error` or `timeout` status carries `error`. `error.code` and `error.retryable` are there only for a failure the function chose: the code it chose and whether it said the work may succeed when it runs again (see [Host Contract](Reference-Host-Contract#errors)). The status code inside `result.statusCode` is the value the function returned, not the HTTP status of the gateway's response.

## 4. Audit event envelope

Audit events are emitted by the control plane on the success path of every mutation and shipped to one or more sinks (stdout JSON, codeQ topic, HMAC-signed webhook). The envelope is the wire shape the sinks marshal — the in-process Go view is `audit.Event` in `internal/audit/event.go`, and the schema below documents the JSON it produces. The contract is append-only: new fields may be added but existing ones are never renamed or removed. The `schema_version` field exists so consumers can fan out on the wire schema independently of the Go struct. Consumers: [ledgerDB-Audit](Enabled-Services-ledgerDB-Audit), [Security](Operators-Security), [Observability](Operators-Observability).

Source: `internal/audit/event.go` (no separate JSON file; the schema below is the transcribed contract).

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.audit.event.v1",
  "type": "object",
  "required": ["schema_version", "ts", "tenant", "action", "resource", "outcome"],
  "properties": {
    "schema_version": { "const": "1" },
    "event_id": { "type": "string", "minLength": 1, "maxLength": 128 },
    "ts": { "type": "string", "format": "date-time" },
    "tenant": { "type": "string", "minLength": 3, "maxLength": 64 },
    "actor": { "type": "string", "maxLength": 256 },
    "action": { "type": "string", "minLength": 1, "maxLength": 128 },
    "resource": { "type": "string", "minLength": 1, "maxLength": 512 },
    "outcome": { "enum": ["success", "denied", "error"] },
    "request_id": { "type": "string", "maxLength": 64 },
    "detail": {
      "type": "object",
      "additionalProperties": true
    }
  },
  "additionalProperties": false
}
```

`action` follows the dotted form `<entity>.<verb>` — for example `function.publish`, `function.alias.set`, `cadence.worker.create`. `resource` is a URN-style identifier such as `fn://tenant/ns/name@v3` or `fn://tenant/ns/name/alias/prod`. `detail` is an open map for additional structured context (`draft_id`, `version`, `alias`); the audit recorder never places secret material or bundle bytes there.

## 5. WorkerBinding

A `WorkerBinding` ties a Cadence task list to a function. The Cadence poller (the `cadence` role of `cs-server`) reads bindings to learn which domain and task list to long-poll, how to map activity names to function refs, and which codecs to apply on the wire. The Go struct is `WorkerBinding` in `internal/domain/cadence.go`; the schema below documents the JSON form. Consumers: [Cadence activities](Event-Sources-Cadence-Activities), [REST-API](Developers-REST-API).

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.api.cadence.worker.v1",
  "type": "object",
  "required": [
    "tenant",
    "namespace",
    "name",
    "domain",
    "tasklist",
    "worker_id",
    "activity_map",
    "pollers",
    "limits",
    "enabled"
  ],
  "properties": {
    "tenant": { "type": "string", "minLength": 3, "maxLength": 64 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "name": { "type": "string", "minLength": 3, "maxLength": 64 },
    "domain": { "type": "string", "minLength": 1, "maxLength": 128 },
    "tasklist": { "type": "string", "minLength": 1, "maxLength": 128 },
    "worker_id": { "type": "string", "minLength": 1, "maxLength": 128 },
    "activity_map": {
      "type": "object",
      "additionalProperties": {
        "type": "object",
        "required": ["function"],
        "properties": {
          "function": { "type": "string", "minLength": 1, "maxLength": 64 },
          "alias": { "type": "string", "minLength": 1, "maxLength": 32 },
          "version": { "type": "integer", "minimum": 1 }
        },
        "additionalProperties": false
      }
    },
    "pollers": {
      "type": "object",
      "properties": {
        "activity": { "type": "integer", "minimum": 1, "maximum": 256 }
      },
      "additionalProperties": false
    },
    "limits": {
      "type": "object",
      "properties": {
        "max_inflight_tasks": { "type": "integer", "minimum": 1, "maximum": 100000 }
      },
      "additionalProperties": false
    },
    "enabled": { "type": "boolean" },
    "input_codec": { "enum": ["", "json", "msgpack", "raw"] },
    "output_codec": { "enum": ["", "json", "msgpack", "raw"] },
    "kind": { "enum": ["", "activity", "workflow"] }
  },
  "additionalProperties": false
}
```

`kind` selects which Cadence task surface the binding polls: `activity` (the default, also used when omitted) long-polls ActivityTasks and routes them through `activity_map`; `workflow` long-polls DecisionTasks and dispatches them to the workflow executor. Workflow bundles are subject to the determinism linter at publish time and fail with `CS_WORKFLOW_NON_DETERMINISTIC` if they call banned APIs.

The request shape of `POST` and `PUT .../cadence/workers`, `CreateWorkerBindingRequest`, omits the server-owned fields (`tenant`, `namespace`): the path carries them. Its `enabled` is optional and defaults to true. The control plane stores the request's `kind` (`activity` when it is left out) and its `input_codec` and `output_codec`, and refuses a codec it does not know with `CS_VALIDATION_UNSUPPORTED_CODEC`. See [REST API](Developers-REST-API#110-cadence-worker-bindings).

## 6. Schedule

A `ScheduleRecord` makes a function run periodically: the control plane registers it as a rule on codeQ, codeQ produces a tick at every slot of the rule, and the invoker runs the function for each tick. The v0.1 form uses `every_seconds`; the E4.01 form adds cron expressions with timezone and jitter. An overlap policy controls what happens when the previous tick is still running. The Go struct is `Schedule` in `internal/domain/schedule.go`; the schema below documents the JSON form. Consumers: [Schedule](Event-Sources-Schedule), [REST API](Developers-REST-API).

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "cs.api.schedule.v1",
  "type": "object",
  "required": [
    "tenant",
    "namespace",
    "name",
    "every_seconds",
    "overlap_policy",
    "ref",
    "enabled",
    "created_at_ms"
  ],
  "properties": {
    "tenant": { "type": "string", "minLength": 3, "maxLength": 64 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "name": { "type": "string", "minLength": 3, "maxLength": 64 },
    "every_seconds": { "type": "integer", "minimum": 0, "maximum": 86400 },
    "overlap_policy": { "enum": ["skip", "queue", "parallel"] },
    "ref": {
      "type": "object",
      "required": ["function"],
      "properties": {
        "function": { "type": "string", "minLength": 1, "maxLength": 64 },
        "alias": { "type": "string", "minLength": 1, "maxLength": 32 },
        "version": { "type": "integer", "minimum": 1 }
      },
      "additionalProperties": false
    },
    "payload": {},
    "enabled": { "type": "boolean" },
    "created_at_ms": { "type": "integer", "minimum": 0 },
    "kind": { "enum": ["", "interval", "cron"] },
    "cron": { "type": "string", "maxLength": 128 },
    "tz": { "type": "string", "maxLength": 64 },
    "jitter_ms": { "type": "integer", "minimum": 0 }
  },
  "additionalProperties": false
}
```

Validation rejects schedules that mix `every_seconds` and `cron` — a schedule is either interval-based (`kind: "interval"`, default when `every_seconds` is set) or cron-based (`kind: "cron"`, used when `cron` is set). `tz` defaults to UTC when empty. A cron rule must also be one that codeQ accepts: in particular Sunday is `0`, not `7`. `jitter_ms` delays every tick of a schedule by the same part of that many milliseconds, which differs from schedule to schedule, so that schedules with the same rule do not all start at once.

Sous stores no tick state for a schedule. The former `ScheduleState` (`next_tick_ms`, `tick_seq`) no longer exists, because codeQ produces the ticks. The message of a tick names only the schedule (`tenant`, `namespace`, `name`); what runs is read from the record when the tick is handled, so a schedule that changed in between runs as it is now.

The create-time request shape, `CreateScheduleRequest`, omits the server-owned fields (`tenant`, `namespace`, `enabled`, `created_at_ms`) and otherwise mirrors the record.
