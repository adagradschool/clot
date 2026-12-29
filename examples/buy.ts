/** Orders a book from whichever of the examples is running, and approves it: `node examples/buy.ts [ID] [yes|no]`. */
import { start } from "../sdk/typescript/clot.ts";
import { approval, order } from "./orders.ts";

const [id = "1", answer = "yes"] = process.argv.slice(2);

// The id says what the work is. Buy it twice, and it's still one order.
const h = await start(order, `order-${id}`, { id, book: "Dune" });
await h.send(approval, answer === "yes");
console.log(await h.result());
