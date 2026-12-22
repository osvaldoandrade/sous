import cs


def handler(event, ctx):
    try:
        cs.kv.get("forbidden:key")
    except cs.HostError as e:
        return {"code": e.code, "message": e.message, "retryable": e.retryable}
    return {"step": 1}
