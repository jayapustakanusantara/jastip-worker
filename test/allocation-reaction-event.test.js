const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");

const source = fs.readFileSync(require.resolve("../index.js"), "utf8");
const route = source.slice(source.indexOf('app.post("/internal/allocation-reaction"'), source.indexOf('/*\n  Internal acknowledgement from Apps Script'));
assert.ok(route.startsWith('app.post("/internal/allocation-reaction"'));

function fixture({ enabled = "true", cached = true, sentSecret = "test-secret" } = {}) {
  let handler;
  const queued = [];
  const redis = {
    isReady: true,
    get: async () => cached ? JSON.stringify({ groupId: "bbw", messageId: "abc123", participant: "fake", instance: "test" }) : null,
    set: async () => {},
    rPush: async (...args) => { queued.push(args); }
  };
  new Function("app", "redis", "process", "require", "Buffer", "SUPPORTED_GROUPS", "BBW_GROUP_ID", "BOOK_SQUAD_GROUP_ID", "reactionKeyCacheName", "ALLOCATION_REACTION_QUEUE", "ALLOCATION_REACTION_PENDING_SECONDS", route)(
    { post(_path, fn) { handler = fn; } }, redis, { env: { BMA_ALLOCATION_REACTION_ENABLED: enabled, REACTION_SYNC_SECRET: "test-secret" } },
    require, Buffer, new Set(["bbw", "po"]), "bbw", "po", () => "fake-key", "test-queue", 60
  );
  const submit = async (sourceSheet, reaction = "✅", groupId = "bbw") => {
    let response;
    const res = { status(code) { this.code = code; return this; }, json(body) { response = { code: this.code, ...body }; } };
    await handler({ get: () => sentSecret, body: { sourceSheet, reaction, groupId, messageId: "abc123" } }, res);
    return response;
  };
  return { submit, queued };
}

for (const emoji of ["🛒", "🟡", "✅"]) {
  test(`queues ${emoji} for the BBW KL Portal alias`, async () => {
    const f = fixture();
    assert.deepEqual(await f.submit("ORDER BBW KL", emoji), { code: 202, ok: true, queued: true });
    assert.equal(f.queued.length, 1);
  });
}
test("keeps legacy allowlist behavior", async () => {
  const f = fixture();
  for (const name of ["ORDER BBW", "ORDER BBW JOGJA", "ORDER BBW GI", "ORDER LIVE"]) {
    assert.equal((await f.submit(name)).code, 202);
  }
  assert.equal((await f.submit("ORDER UNKNOWN")).code, 400);
  assert.equal((await f.submit("ORDER BBW KL", "❌")).code, 400);
  assert.equal(f.queued.length, 4);
});
test("still requires authentication, a BBW group and a cached original", async () => {
  assert.equal((await fixture({ sentSecret: "bad" }).submit("ORDER BBW KL")).code, 401);
  assert.equal((await fixture().submit("ORDER BBW KL", "✅", "po")).reason, "not_bbw");
  assert.equal((await fixture({ cached: false }).submit("ORDER BBW KL")).code, 404);
  assert.equal((await fixture({ enabled: "false" }).submit("ORDER BBW KL")).reason, "allocation_disabled");
});
