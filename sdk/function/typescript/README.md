# @osvaldoandrade/sous-function

Types for functions written for cs-js, the JavaScript runtime of [Sous](https://github.com/osvaldoandrade/sous). The package declares:

- the handler, `CsHandler<E>`;
- the event of each trigger: `CsEvents`, `CsHttpEvent`, `CsCadenceEvent`;
- the context `CsContext`, whose `trigger` narrows its `source` by its `type`;
- the response, `CsResponse`;
- `CsError`;
- the members and the answers of the calls that start and talk to Cadence workflows: `CsWorkflowStart`, `CsWorkflowRef`, `CsWorkflowRetryPolicy`, `CsWorkflowRun`, `CsWorkflowDescription`;
- the helpers `atob`, `btoa`, `TextEncoder`, `TextDecoder`, `Uint8Array.fromBase64` and `toBase64`;
- the global `cs`.

It ships declarations only. The runtime gives a function these globals, so a function imports nothing at run time, and its bundle never carries this package.

```sh
npm install --save-dev @osvaldoandrade/sous-function
```

Name the package in the `types` of `tsconfig.json`, or of `jsconfig.json` for JavaScript checked with `// @ts-check`:

```json
{
  "compilerOptions": {
    "target": "ES2022",
    "lib": ["ES2022"],
    "types": ["@osvaldoandrade/sous-function"],
    "strict": true
  }
}
```

With `types` set, the compiler loads no other `@types` package. That matters for `@types/node`: it declares `TextEncoder` and `TextDecoder` otherwise, and a function does not run on Node. A single file may also start with `/// <reference types="@osvaldoandrade/sous-function" />`. TypeScript 5.7 or newer is needed.

```ts
const handler: CsHandler<CsHttpEvent> = (event, ctx) => {
  const input = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)));
  if (ctx.trigger.type === "http" && ctx.trigger.source.parent_activation_id) {
    cs.log.info("called by", ctx.trigger.source.parent_activation_id);
  }
  const n = cs.kv.incr("ctr:" + input.id);
  if (n > 3) {
    throw new CsError("TOO_MANY", "at most three", { retryable: false });
  }
  return { statusCode: 200, body: String(n) };
};
export default handler;
```

`cs fn init` writes the same declarations next to `function.js` as `cs.d.ts`. Install the package to keep them in one place across functions, or keep `cs.d.ts`; they are the same file.

`index.d.ts` is `internal/runtime/types/cs.d.ts` of the repository, and `npm run generate` copies it. The tests there hold that file to what the runtime gives a function, and to the host contract. `npm test` checks the copy and type-checks the examples under `test/`. See [Creating Functions: JavaScript](https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-JavaScript).

The version of the package is the version of Sous it describes.
