import cs


def handler(event, ctx):
    cs.kv.incr("ctr:n", 2)
    cs.kv.incr("ctr:n", 3)
    return cs.kv.get("ctr:n")
