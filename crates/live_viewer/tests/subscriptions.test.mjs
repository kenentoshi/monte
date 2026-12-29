import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

test("selection controls the event connection", () => {
  const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
  const start = source.indexOf("let events;");
  const end = source.indexOf("\nsyncLadderSubscriptions();", start);
  const connections = [];
  const ladders = new Set(["KURU1.MONUSDC"]);
  const books = new Map();
  let received;
  const context = vm.createContext({
    ladders, books,
    EventSource: class {
      constructor(url) {
        this.url = new URL(url, "https://local.example");
        this.handlers = new Map();
        connections.push(this);
      }
      close() { this.closed = true; }
      addEventListener(name, callback) { this.handlers.set(name, callback); }
    },
    applySnapshot: value => { received = value; },
    applyStrategyLog() {}, loadLogHistory() {}, renderStatus() {},
  });
  vm.runInContext(source.slice(start, end), context);
  const sync = () => vm.runInContext("syncLadderSubscriptions()", context);
  sync();
  assert.equal(connections[0].url.searchParams.get("instruments"), "KURU1.MONUSDC");
  sync();
  assert.equal(connections.length, 1);
  ladders.add("COINBASE.BTCUSD");
  sync();
  assert.equal(connections[0].closed, true);
  assert.equal(connections[1].url.searchParams.get("instruments"), "COINBASE.BTCUSD,KURU1.MONUSDC");
  ladders.delete("KURU1.MONUSDC");
  ladders.add("KURU1.MONUSDC");
  sync();
  assert.equal(connections.length, 2, "reordering does not reconnect");
  books.set("KURU1.MONUSDC", { valid: true });
  ladders.clear();
  sync();
  assert.equal(connections[2].url.searchParams.get("instruments"), "");
  assert.equal(books.size, 0);
  assert.equal(connections[1].closed, true);
  connections[2].handlers.get("snapshot")({ data: '{"books":[]}' });
  assert.equal(received.books.length, 0);
});
