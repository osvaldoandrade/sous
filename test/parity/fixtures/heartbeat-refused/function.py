import cs


def handler(event, ctx):
    try:
        cs.cadence.heartbeat({"step": 1})
    except cs.HostError as e:
        return {"code": e.code, "message": e.message, "retryable": e.retryable}
    return {"step": 1}
