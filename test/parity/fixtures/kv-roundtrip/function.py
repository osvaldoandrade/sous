import cs


def handler(event, ctx):
    cs.kv.set("ctr:hits", event["n"])
    v = cs.kv.get("ctr:hits")
    return {"statusCode": 200, "body": str(v)}
