import cs


def handler(event, ctx):
    try:
        cs.cadence.describe_workflow("billing", "order-7")
    except cs.HostError as e:
        return {"code": e.code, "message": e.message, "retryable": e.retryable}
    return {"described": True}
