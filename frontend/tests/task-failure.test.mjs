import test from "node:test";
import assert from "node:assert/strict";
import { taskFailureMessage } from "../.test-build/task-failure.js";

test("a failed task without a message reports its recorded error count", () => {
  assert.equal(taskFailureMessage({ status: "failed", errors: 3 }), "Task failed with 3 errors");
  assert.equal(taskFailureMessage({ status: "failed", errors: 0, result: { errors: 3 } }), "Task failed with 3 errors");
  assert.equal(taskFailureMessage({ status: "failed", result: { errors: 1 } }), "Task failed with 1 error");
});

test("an explicit error takes precedence over the count", () => {
  assert.equal(taskFailureMessage({ status: "failed", errors: 3, error: "Synthetic failure" }), "Synthetic failure");
});

test("a failed task with no count, and a cancelled task, keep the status message", () => {
  assert.equal(taskFailureMessage({ status: "failed" }), "Task failed");
  assert.equal(taskFailureMessage({ status: "failed", errors: 0, result: {} }), "Task failed");
  assert.equal(taskFailureMessage({ status: "cancelled", errors: 3 }), "Task cancelled");
});
