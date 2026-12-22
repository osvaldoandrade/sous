import json


def handler(event, ctx):
    return {"statusCode": 200, "headers": {"x-parity": "1"}, "body": json.dumps(event, separators=(",", ":"))}
