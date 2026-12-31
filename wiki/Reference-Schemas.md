# Reference: Schemas

These are the JSON documents that Sous stores and passes between its parts. Use this page to check a field's name, type or limits.

| Schema | What it describes | Source |
|---|---|---|
| [Function manifest](#1-function-manifest) | `manifest.json`: what you write for each function | `spec/cs.function.script.v1.json` |
| [InvocationRequest](#2-invocationrequest) | One call of a function, as an invoker receives it | `internal/domain/invocation.go` |
| [InvocationResult](#3-invocationresult) | The outcome of that call | `internal/domain/invocation.go` |
| [Audit event](#4-audit-event-envelope) | One change made through the control plane | `internal/domain/audit.go` |
| [WorkerBinding](#5-workerbinding) | A Cadence task list and the functions that serve it | `internal/domain/cadence.go` |
| [Schedule](#6-schedule) | A rule that runs a function periodically | `internal/domain/schedule.go` |

How to read them:

- All schemas use JSON Schema draft 2020-12.
- Only the manifest has a schema file in the repository. This page copies it verbatim, and tests keep it equal to the control plane's validator. The other schemas here describe the JSON that the Go structs produce.
- New fields may be added to a schema. Accept fields that you do not know.
- For the bodies of the HTTP API, use the [REST API](Developers-REST-API) and its OpenAPI document, `api/openapi/openapi.yaml`.

## 1. Function manifest

`manifest.json`, in the function's bundle, declares the function's runtime, entry file, limits and capabilities. The control plane validates it when you publish a version, and refuses an invalid one with `CS_VALIDATION_MANIFEST_INVALID`. The runtime enforces the capabilities on every host call.

Required fields:

| Field | Value |
|---|---|
| `schema` | `cs.function.script.v1` |
| `entry` | The file that holds the function: letters, digits, `.`, `_`, `/` and `-` |
| `handler` | `default` |
| `limits.timeoutMs` | 1 to 900,000 |
| `limits.memoryMb` | 16 to 4,096 |
| `limits.maxConcurrency` | 1 to 100 |
| `capabilities.kv` | `prefixes` (up to 64) and `ops`: `get`, `set`, `del`, `incr`, `setIf` |
| `capabilities.codeq` | `publishTopics`, up to 64. Topics that start with `cs.` are the platform's |
| `capabilities.http` | `allowHosts` (up to 128) and `timeoutMs` (1 to 30,000) |

A function that uses no keys, topics or hosts still declares the three capabilities, with empty lists.

Optional fields:

| Field | Default | Meaning |
|---|---|---|
| `name` | none | The function's name. `cs fn init` writes it, and a deploy without a name uses it. The control plane does not read it |
| `runtime` | `cs-js` | `cs-js`, `cs-python` or `cs-wasm` |
| `runtimeVersion` | the latest installed | A pin of the runtime's version, such as `cs-js@1` or `python3.12` |
| `capabilities.invoke` | no functions | The functions it may call. See [Calling another function](Programming-Model-Functions#calling-another-function) |
| `capabilities.cadence` | no domains | The Cadence domains whose workflows it may start and talk to. See [Workflow Clients](Programming-Model-Workflow-Clients) |
| `imports` | none | The JavaScript dependencies frozen into the bundle at publish |
| `cadence.kind` | `activity` | `workflow` turns on the determinism check at publish |
| `durability` | `sync` | When the activation of a synchronous call is written. See [Durability](Programming-Model-Functions#durability-of-activations) |
| `sampling` | keep all | Which activations are kept in full. See [Activation sampling](Operators-Observability#activation-sampling) |
| `logs` | `end` | `live` also writes the log while the function runs. See [Live logs](Programming-Model-Functions#live-logs) |

The control plane ignores fields that it does not know, so check your spelling: a misspelled optional field has no effect and gives no error.

The full schema:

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

## 2. InvocationRequest

Every call of a function becomes an `InvocationRequest`, whatever the trigger. The invoker is its only consumer.

| The call | Who builds the request | How it reaches the invoker |
|---|---|---|
| An HTTP request | The HTTP gateway | Directly |
| A synchronous `:invoke` | The control plane | Directly |
| A Cadence activity | The Cadence poller | Directly |
| An asynchronous `:invoke` | The control plane | Through the codeQ topic `cs.invoke` |
| A schedule tick, a subscription message | The invoker, from what it took from codeQ | Already there |
| `cs.invoke` in a function | The invoker, from the calling function | Already there |

"Directly" is a function call when the `invoker` role runs in the same process. Otherwise it is `POST /internal/v1/invoke` on the invoker's listener.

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
    "tenant": { "type": "string", "minLength": 2, "maxLength": 63 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "ref": {
      "type": "object",
      "required": ["function"],
      "properties": {
        "function": { "type": "string", "minLength": 1, "maxLength": 64 },
        "alias": { "type": "string", "minLength": 2, "maxLength": 32 },
        "version": { "type": "integer", "minimum": 1 }
      },
      "additionalProperties": false
    },
    "trigger": {
      "type": "object",
      "required": ["type", "source"],
      "properties": {
        "type": { "enum": ["http", "schedule", "cadence", "api", "subscription", "invoke"] },
        "source": { "type": "object" },
        "sampling": {
          "type": "object",
          "description": "Which activations are kept in full. It takes the place of the version's own policy.",
          "properties": {
            "mode": { "enum": ["always", "head", "tail", "probabilistic"] },
            "head_per_minute": { "type": "integer" },
            "tail_on_error": { "type": "boolean" },
            "tail_on_slow_ms": { "type": "integer" },
            "probability": { "type": "number", "minimum": 0, "maximum": 1 }
          },
          "additionalProperties": false
        }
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
    "cadence_task_token": {
      "type": "string",
      "contentEncoding": "base64",
      "description": "The token of the Cadence activity that the invocation runs. The invoker records heartbeats with it. The function does not see it."
    },
    "keyed": {
      "type": "boolean",
      "description": "The caller named the activation, as a call with an Idempotency-Key does, and may call again under that name. The activation is recorded before the caller gets the response, whatever the function's durability."
    }
  },
  "additionalProperties": false
}
```

**`event`** can be any JSON value: each trigger fills it with what the function receives. For a Cadence activity it carries the input as undecoded bytes in base64, with the name of the binding's codec. See [Triggers and their events](Reference-Host-Contract#triggers-and-their-events).

**`trigger.source`** says where the call came from. The function reads it as `ctx.trigger.source`.

| `trigger.type` | Keys of `trigger.source` |
|---|---|
| `http` | `path`, `traceparent`, and `parent_activation_id` when the request carried `X-CS-Parent-Activation` |
| `api` | `path`, `mode` (`sync` or `async`) |
| `schedule` | `schedule_name`, `tick_id` |
| `subscription` | `binding`, `topic`, `envelope_id`, `delivery` |
| `cadence` | `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType`, `attempt`; and `local`, set to `true`, in a local activity |
| `invoke` | `parent_activation_id`: the activation that called `cs.invoke`; `root_activation_id`: the root of its tree; `depth`: how many `cs.invoke` calls lead from that root to this activation |

Queued work (an asynchronous API call, a tick, a message) also carries `attempt`, the number of the attempt from 1. From the second attempt on it carries `retry_of`, the activation ID of the first. See [Retries and Dead Letters](Managing-Functions-Retries).

## 3. InvocationResult

When the function ends or times out, the invoker returns an `InvocationResult`.

- **A caller that waits** (the gateway, the control plane for a synchronous `:invoke`, the Cadence poller) receives it as the response to its direct call.
- **For queued work** the invoker submits it to codeQ as the result of the task.

`cs.results.v1` is only the schema's name. There is no topic of results to read.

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

- `result` and `error` exclude each other. The status `success` has a `result`; `error` and `timeout` have an `error`.
- `result.statusCode` is the status that the function returned.
- `error.code` and `error.retryable` appear only when the function chose its failure. See [Errors](Reference-Host-Contract#errors).
- `error.stack` is reserved. The runtimes put a stack trace in `error.message`.

The control plane answers a synchronous `:invoke` with a slightly different shape, `InvokeResult` in the OpenAPI document: `activation_id`, `status`, `duration_ms`, `result` and `error`. There the last two are `null` when absent, and there is no `request_id`.

## 4. Audit event envelope

The control plane emits an audit event after each change that succeeds. It sends the event to the one sink you configure in `plugins.audit.sink`: standard output, a codeQ topic or a webhook signed with HMAC. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the sinks and [Security](Operators-Security#audit) for how to use the events.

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
    "tenant": { "type": "string", "minLength": 2, "maxLength": 63 },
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

| Field | Meaning |
|---|---|
| `schema_version` | `1`. Fields may be added within a version, but none is renamed or removed |
| `event_id` | Identifies the event. Use it to drop duplicates |
| `ts` | When the event was emitted, after the change was stored |
| `actor` | The subject of the principal who made the change |
| `action` | `<entity>.<verb>`, such as `function.publish`, `function.alias.set` or `cadence.worker.create` |
| `resource` | What changed, as a URN: `fn://tenant/ns/name@v3`, `fn://tenant/ns/name/alias/prod`, `schedule://tenant/ns/name` |
| `outcome` | `success`. The schema also has `denied` and `error`, which the control plane does not emit today |
| `request_id` | The request's `X-Request-Id` |
| `detail` | More context, such as `draft_id`, `version` or `alias`. It never holds secrets or bundle bytes |

## 5. WorkerBinding

A `WorkerBinding` ties a Cadence task list to functions. The Cadence poller reads it to learn which domain and task list to poll, which function runs each activity type, and which codecs to use. See [Cadence Activities](Event-Sources-Cadence-Activities#worker-bindings).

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
    "tenant": { "type": "string", "minLength": 2, "maxLength": 63 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "name": { "type": "string", "minLength": 3, "maxLength": 64 },
    "domain": { "type": "string", "minLength": 1, "maxLength": 128 },
    "tasklist": { "type": "string", "minLength": 1, "maxLength": 128 },
    "worker_id": { "type": "string", "minLength": 1, "maxLength": 128 },
    "activity_map": {
      "type": "object",
      "minProperties": 1,
      "additionalProperties": {
        "type": "object",
        "required": ["function"],
        "properties": {
          "function": { "type": "string", "minLength": 1, "maxLength": 64 },
          "alias": { "type": "string", "minLength": 2, "maxLength": 32 },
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

`kind` selects what the binding polls:

| `kind` | Polls | Runs |
|---|---|---|
| `activity`, the default | Activity tasks | The function that `activity_map` names for the activity type |
| `workflow` | Decision tasks | The workflow executor |

Workflow code must be deterministic. A publish that calls a banned API fails with `CS_WORKFLOW_NON_DETERMINISTIC`.

**To create or change a binding,** send a `CreateWorkerBindingRequest` to `POST` or `PUT .../cadence/workers`. It differs from the record:

| Field | In the request |
|---|---|
| `tenant`, `namespace` | Not accepted: the path carries them |
| `enabled` | Optional, `true` by default |
| `kind` | Optional, stored as `activity` when left out |
| `pollers.activity` | Optional. 0 means 1 |
| `limits.max_inflight_tasks` | Optional. 0 means `cs_cadence_poller.limits.max_inflight_tasks_default` |
| `input_codec`, `output_codec` | Optional. Empty means `json`. An unknown codec fails with `CS_VALIDATION_UNSUPPORTED_CODEC` |

See [REST API](Developers-REST-API#110-cadence-worker-bindings).

## 6. Schedule

A `Schedule` runs a function periodically. The control plane registers it as a rule on codeQ, codeQ produces a tick at every slot of the rule, and the invoker runs the function for each tick. See [Schedule](Event-Sources-Schedule).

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
    "tenant": { "type": "string", "minLength": 2, "maxLength": 63 },
    "namespace": { "type": "string", "minLength": 1, "maxLength": 64 },
    "name": { "type": "string", "minLength": 3, "maxLength": 64 },
    "every_seconds": { "type": "integer", "minimum": 0, "maximum": 86400 },
    "overlap_policy": { "enum": ["skip", "queue", "parallel"] },
    "ref": {
      "type": "object",
      "required": ["function"],
      "properties": {
        "function": { "type": "string", "minLength": 1, "maxLength": 64 },
        "alias": { "type": "string", "minLength": 2, "maxLength": 32 },
        "version": { "type": "integer", "minimum": 1 }
      },
      "additionalProperties": false
    },
    "payload": {},
    "enabled": { "type": "boolean" },
    "created_at_ms": { "type": "integer", "minimum": 0 },
    "kind": { "enum": ["", "interval", "cron"] },
    "cron": { "type": "string" },
    "tz": { "type": "string" },
    "jitter_ms": { "type": "integer", "minimum": 0, "maximum": 3600000 }
  },
  "additionalProperties": false
}
```

A schedule is either an interval or a cron rule, never both. A request that sets `every_seconds` and `cron` is refused with `CS_VALIDATION_FAILED`.

| Field | Meaning |
|---|---|
| `kind` | `interval` or `cron`. When you leave it out, it is `cron` if `cron` is set, and `interval` otherwise |
| `every_seconds` | The interval, 1 to 86,400. It is 0 in a cron schedule |
| `cron` | A cron expression of five fields. Sunday is `0` or `7`. codeQ must accept the rule too |
| `tz` | The IANA time zone of the cron rule, UTC when empty |
| `overlap_policy` | What a tick does while the previous run has not finished: `skip` (the default), `queue` or `parallel` |
| `jitter_ms` | Delays every tick of the schedule by the same amount, below this many milliseconds. The amount differs between schedules, so schedules with the same rule do not all start at once |
| `payload` | The event that the function receives |

A tick names only the schedule (`tenant`, `namespace`, `name`). Sous reads the record when it handles the tick, so a schedule that changed in between runs as it is now.

**To create a schedule,** send a `CreateScheduleRequest`. It has the fields of the record without `tenant`, `namespace`, `enabled` and `created_at_ms`, which the server sets.
