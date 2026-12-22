import cs


def handler(event, ctx):
    cs.log.info("parity-info")
    cs.log.warn("parity-warn")
    cs.log.error("parity-error")
    return {"statusCode": 200, "body": "ok"}
