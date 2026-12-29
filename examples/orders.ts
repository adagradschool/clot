/** An order in a shop that only pretends: it takes the money, waits up to three days for a yes, and then ships it or pays it back.
 *
 *     clot dev examples/orders.ts
 *     node examples/buy.ts          # in another terminal
 */
// With the package installed, this is `from "useclot"`.
import { Interrupted, key, progress, serve, signal, step, workflow } from "../sdk/typescript/clot.ts";

export type Item = { id: string; book: string };
type Receipt = { txn: string };

// Steps are the only place where something happens to the outside. A real bank would look at the key, to spot a repeat.
const charge = step("charge", async (item: Item): Promise<Receipt> => {
  if (Math.random() < 0.3) throw new Error("the bank doesn't answer");     // tried again until it works
  return { txn: `txn-${item.id}-${key()}` };
});
const refund = step("refund", async (_receipt: Receipt) => {});
const ship = step("ship", async (_item: Item) => {});
const text = step("text", async (_item: Item) => {}, { once: true });       // rather not at all than twice

export const approval = signal<boolean>("approval");

export const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  progress("paid");
  if (!(await approval.wait("3d"))) {
    await refund(receipt);
    return "cancelled";
  }
  await ship(item);
  try {
    await text(item);
  } catch (e) {
    if (!(e instanceof Interrupted)) throw e;     // nobody knows whether it was sent
  }
  return "shipped";
});

if (import.meta.main ?? process.argv[1]?.endsWith("orders.ts")) serve([order]);
