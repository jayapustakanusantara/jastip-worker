const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

const { FakeRedis, loadWorker: loadHarness } = require("./worker-harness.cjs");
function loadWorker(redis, reaction) {
  return loadHarness({ redis, fetch: reaction }).hooks;
}

const bookSquad = "120363214326633370@g.us";
const baseJob = { groupId: bookSquad, messageId: "m-1", participant: "628123@s.whatsapp.net", instance: "Jastip-bot" };
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function testSuccessfulBookSquadReaction() {
  const redis = new FakeRedis();
  const calls = [];
  const hooks = loadWorker(redis, async (_url, init) => { calls.push(JSON.parse(init.body)); return { ok: true, text: async () => "{}" }; });
  assert.equal(await hooks.enqueueInitialReaction_(baseJob), "queued");
  hooks.initialReactionWorker(redis, 1); await pause(15);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].reaction, "✅");
}

async function testBbwInitialReactionStaysCart() {
  const redis = new FakeRedis();
  const calls = [];
  const hooks = loadWorker(redis, async (_url, init) => { calls.push(JSON.parse(init.body)); return { ok: true, text: async () => "{}" }; });
  const bbwJob = { ...baseJob, groupId: "120363414084709085@g.us", messageId: "bbw-1" };
  assert.equal(await hooks.enqueueInitialReaction_(bbwJob), "queued");
  hooks.initialReactionWorker(redis, 1); await pause(15);
  assert.equal(calls[0].reaction, "🛒");
}

async function testRetriesDoNotCancelOrder() {
  const redis = new FakeRedis();
  let calls = 0;
  const hooks = loadWorker(redis, async () => { calls += 1; return { ok: false, status: 404, text: async () => "message not found" }; });
  assert.equal(await hooks.enqueueInitialReaction_(baseJob), "queued");
  hooks.initialReactionWorker(redis, 1); await pause(30);
  assert.equal(calls, 1, "retry is scheduled durably, not slept inline");
  const pendingName = hooks.reactionKeyCacheName(bookSquad, "m-1") + ":pending-initial-reaction";
  assert.equal(JSON.parse(await redis.get(pendingName)).attempts, 1);
  assert.notEqual(await redis.zScore("jastip:initial-reaction:retry-schedule", pendingName), null);
  assert.equal(await redis.exists(hooks.deletedOrderKey(bookSquad, "m-1")), 0, "reaction error is not a deletion tombstone");
}

async function testValidDeleteSuppressesReaction() {
  const redis = new FakeRedis();
  let calls = 0;
  const hooks = loadWorker(redis, async () => { calls += 1; return { ok: true, text: async () => "{}" }; });
  await redis.set(hooks.deletedOrderKey(bookSquad, "m-1"), "1");
  assert.equal(await hooks.enqueueInitialReaction_(baseJob), "deleted");
  await pause(5);
  assert.equal(calls, 0);
}

async function testRecoveryRequeuesPendingReaction() {
  const redis = new FakeRedis();
  const hooks = loadWorker(redis, async () => ({ ok: true, text: async () => "{}" }));
  const pendingName = hooks.reactionKeyCacheName(bookSquad, "m-restart") + ":pending-initial-reaction";
  await redis.set(pendingName, JSON.stringify({ ...baseJob, messageId: "m-restart", emoji: "✅" }));
  await redis.sAdd("jastip:initial-reaction:pending-index", pendingName);
  await hooks.recoverPendingInitialReactions_();
  assert.deepEqual(redis.lists.get("jastip:initial-reaction:queue"), [pendingName]);
}

function testBlockingReadsUseDedicatedConnections() {
  const source = fs.readFileSync(require.resolve("../index.js"), "utf8");
  assert.match(source, /const orderBlockingRedis = redis\.duplicate\(\)/);
  assert.match(source, /const initialReactionBlockingRedis = redis\.duplicate\(\)/);
  assert.match(source, /const allocationReactionBlockingRedis = redis\.duplicate\(\)/);
  assert.match(source, /const privateRecapBlockingRedis = redis\.duplicate\(\)/);
  assert.match(source, /blockingRedis\.brPopLPush\(/);
  assert.match(source, /blockingClient\.blPop\(/);
}

(async () => {
  await testSuccessfulBookSquadReaction();
  await testBbwInitialReactionStaysCart();
  await testRetriesDoNotCancelOrder();
  await testValidDeleteSuppressesReaction();
  await testRecoveryRequeuesPendingReaction();
  testBlockingReadsUseDedicatedConnections();
  console.log("reaction-queue tests passed");
})().catch((err) => { console.error(err); process.exitCode = 1; });
