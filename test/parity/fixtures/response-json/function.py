import cs


# The handler need not be named handler when @cs.handler marks it, as the
# default export of cs-js need not be named.
@cs.handler
def respond(event, ctx):
    return {"ok": True}
