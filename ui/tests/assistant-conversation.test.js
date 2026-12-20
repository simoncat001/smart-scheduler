import assert from "node:assert/strict";
import test from "node:test";
import Conversation from "../src/components/assistant-conversation.js";

function conversation() {
  const ticks = [];
  const state = Object.assign(Conversation.data(), Conversation.methods, {
    $refs: {}, $emit() {}, $nextTick(fn) { ticks.push(fn); },
  });
  return { state, render() { ticks.splice(0).forEach(fn => fn()); } };
}

test("a new answer reveals its beginning while preserving the position of a reader in older messages", () => {
  const { state, render } = conversation();
  const transcript = {
    scrollHeight: 500, clientHeight: 200, scrollTop: 300,
    getBoundingClientRect() { return {top:100}; },
    querySelector() { return {getBoundingClientRect:() => ({top:240})}; },
  };
  state.$refs.transcript = transcript;
  state.record("session-a", "第一问", "长回复", []);
  transcript.scrollHeight = 1100;
  render();
  assert.equal(transcript.scrollTop, 424);
  assert.equal(state.sessionTitle(state.sessions[0]), "第一问");
  assert.match(state.announcement, /第 1 轮/);
  transcript.scrollTop = 60;
  state.record("session-a", "第二问", "下一份长回复", []);
  render();
  assert.equal(transcript.scrollTop, 60);
  assert.match(state.announcement, /第 2 轮/);
  state.select("session-b", [{question:"不同会话的首问", answer:"之前的回复"}]);
  assert.equal(state.announcement, "");
  assert.equal(state.sessionTitle({session_id:"session-b"}), "不同会话的首问");
});

test("quickly closing the session drawer restores focus only to its opener", () => {
  const { state, render } = conversation();
  const focused = [];
  state.$refs.menu = {focus() { focused.push("menu"); }};
  state.$refs.railClose = {focus() { focused.push("close"); }};
  state.openRail();
  state.closeRail();
  render();
  assert.deepEqual(focused, ["menu"]);
});
