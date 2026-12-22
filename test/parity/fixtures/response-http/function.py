def handler(event, ctx):
    return {"statusCode": 201, "headers": {"x-parity": "1"}, "body": "created"}
