# A cs-python function is handler(event, ctx), a function at the top level of
# function.py: the runtime calls it for each invocation, and what it returns
# is the response. What it logs with cs.log, or prints, becomes the log of the
# activation. cs.pyi, next to this file, declares the module cs for an editor,
# as the distribution sous-function does once installed.
import json

import cs


def handler(event, ctx):
    cs.log.info("{{.Name}} runs activation", ctx["activation_id"])
    return {
        "statusCode": 200,
        "headers": {"content-type": "application/json"},
        "body": json.dumps({"ok": True, "event": event}),
    }
