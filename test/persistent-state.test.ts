import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PersistentState } from "../src/core/persistent-state.js";
import { initialPersistentState } from "../src/core/storage.js";

describe("Persistent log updates", () => {
  it("keeps the previous in-memory log when saving fails", () => {
    const state = new PersistentState({
      load: () => initialPersistentState,
      save: () => { throw new Error("disk full"); },
    });
    assert.throws(() => state.replaceLog([{ term: 1, command: "unsaved" }]), /disk full/);
    assert.equal(state.log.lastIndex, 0);
    assert.equal(state.currentTerm, 0);
  });
});
