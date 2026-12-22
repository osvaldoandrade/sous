import cs


def handler(event, ctx):
    cs.log.info(cs.env.get("API_KEY"))
    if cs.env.get("NOPE") is not None:
        return {"step": 2}
    return cs.env.list()
