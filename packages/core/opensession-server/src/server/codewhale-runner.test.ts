import { expect, test } from "bun:test";
import { isCodewhaleModel, mapCodewhaleEvent } from "./codewhale-runner";

test("codewhale model ids are recognized", () => {
  expect(isCodewhaleModel("codewhale/runtime")).toBe(true);
  expect(isCodewhaleModel("codewhale")).toBe(true);
  expect(isCodewhaleModel("pi/anthropic/claude-opus-5")).toBe(false);
});

test("runtime item.delta becomes a text chunk", () => {
  expect(
    mapCodewhaleEvent({
      event: "item.delta",
      item_id: "item_1",
      payload: { text: "hello" },
    }),
  ).toEqual({ type: "text_chunk", text: "hello", blockId: "item_1" });
});

test("runtime turn.completed terminates the Open Session run", () => {
  expect(mapCodewhaleEvent({ event: "turn.completed", payload: {} })).toEqual({
    type: "done",
    provider: "codewhale",
  });
});

test("runtime tool_call items map to tool_use / tool_result", () => {
  expect(
    mapCodewhaleEvent({
      event: "item.started",
      payload: { item: { kind: "tool_call", id: "c1", name: "read_file", input: { path: "a" } } },
    }),
  ).toMatchObject({ type: "tool_use", toolName: "read_file", toolUseId: "c1" });
  expect(
    mapCodewhaleEvent({
      event: "item.completed",
      payload: { item: { kind: "tool_call", id: "c1", summary: "ok" } },
    }),
  ).toMatchObject({ type: "tool_result", toolUseId: "c1", result: "ok" });
});