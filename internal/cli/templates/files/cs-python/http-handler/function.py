# A cs-python function reads one request as JSON from standard input and
# prints its response as JSON on the last line of standard output; what it
# writes to standard error becomes the log of the activation. cs_python.pyi,
# next to this file, declares both for an editor.
import json
import sys

req = json.load(sys.stdin)
cs_log("info", "{{.Name}} runs activation " + req["ctx"]["activation_id"])  # noqa: F821, a builtin of cs-python
print(json.dumps({
    "statusCode": 200,
    "headers": {"content-type": "application/json"},
    "body": json.dumps({"ok": True, "event": req["event"]}),
}))
