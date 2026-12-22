import cs


def handler(event, ctx):
    if not cs.kv.set_if("ctr:lock", "first", if_absent=True):
        return {"step": 1}
    if cs.kv.set_if("ctr:lock", "second", if_absent=True):
        return {"step": 2}
    if not cs.kv.set_if("ctr:lock", "third", equals="first"):
        return {"step": 3}
    if cs.kv.set_if("ctr:lock", "fourth", equals="first"):
        return {"step": 4}
    return cs.kv.get("ctr:lock")
