import cs


def handler(event, ctx):
    raise cs.CsError("ORDER_MISSING", "no such order", retryable=False)
