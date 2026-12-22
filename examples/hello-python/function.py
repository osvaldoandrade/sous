# Greets whoever the event names. A cs-python function is a handler(event, ctx)
# at the top level of function.py: what it returns is the answer, and what it
# logs, or prints, is the activation's log. internal/runtime/types/cs_python.pyi
# declares the module cs and both documents.
import json

import cs


def handler(event, ctx):
    name = event.get("name") or "world"
    cs.log.info("greeting", name, "for", ctx["principal"]["sub"])
    return {
        "statusCode": 200,
        "headers": {"content-type": "application/json"},
        "body": json.dumps({"message": "hello, " + name}, separators=(",", ":")),
    }
