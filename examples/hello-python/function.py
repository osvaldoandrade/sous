# Greets whoever the event names. A cs-python function reads its request
# from standard input and prints its response on the last line of standard
# output; see internal/runtime/types/cs_python.pyi for both.
import json
import sys

req = json.load(sys.stdin)
name = req["event"].get("name") or "world"
cs_log("info", "greeting %s for %s" % (name, req["ctx"]["principal"]["sub"]))  # noqa: F821, a builtin of cs-python
print(json.dumps({
    "statusCode": 200,
    "headers": {"content-type": "application/json"},
    "body": json.dumps({"message": "hello, " + name}, separators=(",", ":")),
}))
