import cs


def handler(event, ctx):
    cs.kv.get("forbidden:key")
    return {"statusCode": 200, "body": "ok"}
