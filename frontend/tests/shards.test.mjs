import assert from "node:assert/strict";
import { test } from "node:test";
import { shardOf } from "./shards.mjs";

const visuals = ["visual-desktop-dark", "visual-desktop-light", "visual-phone-dark", "visual-phone-light"];
const names = ["shell-ui", "page-titles-ui", "a-new-ui", "tokens-type-ui", ...visuals];

test("every check runs in exactly one shard", () => {
  for (const parts of [1, 2, 6, 12]) {
    const shards = Array.from({ length: parts }, (_, index) => shardOf(names, index + 1, parts));
    assert.deepEqual(shards.flat().sort(), [...names].sort());
  }
  assert.deepEqual(shardOf(names, 1, 1), names);
});

test("the long screenshot projects do not share a shard", () => {
  for (let part = 1; part <= 6; part++) {
    assert.ok(shardOf(names, part, 6).filter(name => visuals.includes(name)).length <= 1);
  }
});
