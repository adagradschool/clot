# useclot

Ordinary functions that go on where they were after a crash.

```ts
// orders.ts
import { key, serve, sleep, step, workflow } from "useclot";

const charge = step("charge", (item: { id: string }) => pay(item, key()));
const remind = step("remind", (item: { id: string }) => mail(item));

const order = workflow("order", async (item: { id: string }) => {
  const receipt = await charge(item);      // kept, so nothing that goes wrong later charges again
  await sleep("3d");                       // three days, on disk
  await remind(item);
  return receipt;
});

serve([order]);
```

```sh
npm install useclot
npx clot dev orders.ts
```

You need Node 22.18 or later to run `.ts` files as they are, or Bun.

**It's early.** Nobody uses it for real yet, and the format of the log can still change.

**What's in here:** the SDK, and the engine for SYSTEMS. On other systems there's no engine, but clients and workers can use one that runs elsewhere.
