const {test}=require('node:test');
const assert=require('node:assert/strict');
const {loadWorker,FakeRedis}=require('./worker-harness.cjs');
const bbw='120363414084709085@g.us',po='120363214326633370@g.us';
const base={messageId:'msg-test-1',groupId:bbw,participant:'123@lid',participantAlt:'628123456789@s.whatsapp.net',text:'FIX +2',quotedProduct:'Buku Cerita Anak\n50.000',instance:'Jastip-bot'};
const response=(body,status=200)=>({ok:status>=200&&status<300,status,text:async()=>body});
const settle=()=>new Promise(r=>setImmediate(r));
for(const body of ['ACCEPTED','QUEUED','ALREADY QUEUED'])test('order ACK '+body,async()=>{const {hooks}=loadWorker({fetch:async()=>response(body)});assert.equal(await hooks.sendJobToAppsScript(base),body);});
for(const body of ['CANCELLED','ALREADY CANCELLED','PROTECTED'])test('delete ACK '+body,async()=>{const {hooks}=loadWorker({fetch:async()=>response(body)});assert.equal(await hooks.sendJobToAppsScript({...base,action:'CANCEL_DELETED_MESSAGE'}),body);await assert.rejects(()=>hooks.sendJobToAppsScript(base));});
for(const body of ['ERROR: QUEUE BUSY','ERROR: SHEET WRITE FAILED','','<html>Google login</html>','CONTACT_MAP_ACCEPTED 1','ACCEPTED extra'])test('HTTP 200 rejects '+body,async()=>{const {hooks}=loadWorker({fetch:async()=>response(body)});await assert.rejects(()=>hooks.sendJobToAppsScript(base),e=>e.retryable!==false);});
for(const body of ['WORKER UNAUTHORIZED','WORKER SECRET NOT SET','CONTACT_MAP_UNAUTHORIZED'])test('auth ACK is permanent '+body,async()=>{const {hooks}=loadWorker({fetch:async()=>response(body)});await assert.rejects(()=>hooks.sendJobToAppsScript(base),e=>e.retryable===false);});
for(const status of [401,403,429,500,503])test('HTTP '+status,async()=>{const {hooks}=loadWorker({fetch:async()=>response('body',status)});await assert.rejects(()=>hooks.sendJobToAppsScript(base),e=>(e.retryable===false)===[401,403].includes(status));});
test('missing local secret fails before fetch',async()=>{let calls=0;const {hooks}=loadWorker({env:{WORKER_SECRET:''},fetch:async()=>{calls++;}});await assert.rejects(()=>hooks.sendJobToAppsScript(base),e=>e.retryable===false);assert.equal(calls,0);});
test('network failure stays retryable',async()=>{const {hooks}=loadWorker({fetch:async()=>{throw Error('network');}});await assert.rejects(()=>hooks.sendJobToAppsScript(base),e=>e.retryable!==false);});
for(const body of ['ACCEPTED','QUEUED','ALREADY QUEUED'])test('queue ACK never sends premature reaction: '+body,async()=>{
 const calls=[];const h=loadWorker({fetch:async(url)=>{calls.push(url);return response(body);}});await h.redis.lPush('jastip:queue',JSON.stringify(base));h.hooks.worker();await settle();await settle();
 assert.equal(await h.redis.lLen('jastip:processing'),0);assert.equal(await h.redis.lLen('jastip:initial-reaction:queue'),0);assert.equal(calls.length,1);
});
for(const body of ['ERROR: QUEUE BUSY','ERROR: SHEET WRITE FAILED'])test('transient error retains durable delayed retry: '+body,async()=>{
 const h=loadWorker({fetch:async()=>response(body)});await h.redis.lPush('jastip:queue',JSON.stringify(base));h.hooks.worker();await settle();await settle();
 assert.equal(await h.redis.lLen('jastip:processing'),0);const scheduled=await h.redis.zRangeByScore('jastip:sheet-retry:delayed',0,Infinity);assert.equal(scheduled.length,1);assert.equal(JSON.parse(scheduled[0]).bridgeRetry,1);assert.equal(await h.redis.lLen('jastip:initial-reaction:queue'),0);
 // Release the existing durable dispatcher; the mocked clock simply makes this job due.
 h.redis.sorted.get('jastip:sheet-retry:delayed').set(scheduled[0],0);h.hooks.sheetRetryDispatcher_();await settle();assert.equal(await h.redis.lLen('jastip:queue'),1);
});
test('auth failures quarantine once, never retry or ❌',async()=>{
 let calls=0;const h=loadWorker({fetch:async()=>{calls++;return response('WORKER UNAUTHORIZED');}});await h.redis.lPush('jastip:queue',JSON.stringify(base));h.hooks.worker();await settle();await settle();
 assert.equal(calls,1);assert.equal(await h.redis.lLen('jastip:dead'),1);assert.equal(await h.redis.lLen('jastip:processing'),0);assert.equal(h.redis.sorted.size,0);
});
test('contact ACK requires exact format and auth is permanent',async()=>{
 for(const [body,ok]of [['CONTACT_MAP_ACCEPTED 1',true],['CONTACT_MAP_ACCEPTED 0',true],['CONTACT_MAP_ACCEPTED_BROKEN',false],['ERROR: write failed',false]]){const h=loadWorker({fetch:async()=>response(body)});if(ok)assert.equal(await h.hooks.sendContactMappingsToAppsScript_([]),body);else await assert.rejects(()=>h.hooks.sendContactMappingsToAppsScript_([]));}
 const h=loadWorker({fetch:async()=>response('CONTACT_MAP_UNAUTHORIZED')});await assert.rejects(()=>h.hooks.sendContactMappingsToAppsScript_([]),e=>e.retryable===false);
});
test('contact auth failure moves exact raw payload to quarantine',async()=>{
 const h=loadWorker({fetch:async()=>response('CONTACT_MAP_UNAUTHORIZED')});const raw=JSON.stringify({lid:'123@lid',phone:'628123456789@s.whatsapp.net'});await h.redis.lPush('jastip:contact-map:queue',raw);h.hooks.contactMapWorker();await settle();await settle();
 assert.deepEqual(await h.redis.lRange('jastip:contact-map:dead',0,-1),[raw]);assert.equal(await h.redis.lLen('jastip:contact-map:queue'),0);assert.equal(await h.redis.lLen('jastip:contact-map:processing'),0);
});
async function request(handler,body,secret){const result={};await handler({body,get:()=>secret},{status(n){result.status=n;return this;},json(v){result.body=v;return this;}});return result;}
for(const groupId of [bbw,po])test('verified callback queues correct reaction and deduplicates '+groupId,async()=>{
 const calls=[];const h=loadWorker({fetch:async(url,init)=>{calls.push(JSON.parse(init.body));return response('{}');}});const j={...base,groupId};await h.hooks.cacheReactionKey(j);const handler=h.routes.get('POST /internal/order-recorded-reaction');
 assert.equal((await request(handler,j,'wrong')).status,401);assert.equal(await h.redis.lLen('jastip:initial-reaction:queue'),0);
 assert.equal((await request(handler,j,'test-only-worker-secret')).status,202);await request(handler,j,'test-only-worker-secret');assert.equal(await h.redis.lLen('jastip:initial-reaction:queue'),1);
 h.hooks.initialReactionWorker(h.redis,1);await settle();await settle();assert.equal(calls.length,1);assert.equal(calls[0].reaction,groupId===po?'✅':'🛒');
});
for(const emoji of ['🛒','🟡','✅'])test('allocation reaction '+emoji+' retains cached reference',async()=>{
 const calls=[];const h=loadWorker({fetch:async(url,init)=>{calls.push(JSON.parse(init.body));return response('{}');}});await h.hooks.cacheReactionKey(base);await h.hooks.processAllocationReaction_({...base,emoji});assert.equal(calls[0].reaction,emoji);assert.equal(calls[0].key.id,base.messageId);
});
test('deleted order callback cannot trigger success reaction',async()=>{const h=loadWorker();await h.redis.set(h.hooks.deletedOrderKey(po,base.messageId),'1');assert.equal((await request(h.routes.get('POST /internal/order-recorded-reaction'),{...base,groupId:po},'test-only-worker-secret')).status,410);assert.equal(await h.redis.lLen('jastip:initial-reaction:queue'),0);});
test('Redis quarantine failure keeps processing job for restart recovery',async()=>{const h=loadWorker({fetch:async()=>response('WORKER UNAUTHORIZED')});const raw=JSON.stringify(base);await h.redis.lPush('jastip:queue',raw);h.redis.eval=async()=>{throw Error('Redis unavailable');};h.hooks.worker();await settle();assert.deepEqual(await h.redis.lRange('jastip:processing',0,-1),[raw]);});
test('temporary contact failure requeues exact payload instead of acknowledging it',async()=>{
 const h=loadWorker({fetch:async()=>response('ERROR: SHEET WRITE FAILED')});const raw=JSON.stringify({lid:'123@lid',phone:'628123456789@s.whatsapp.net'});await h.redis.lPush('jastip:contact-map:queue',raw);h.hooks.contactMapWorker();await settle();await settle();
 assert.deepEqual(await h.redis.lRange('jastip:contact-map:queue',0,-1),[raw]);assert.equal(await h.redis.lLen('jastip:contact-map:processing'),0);assert.equal(await h.redis.lLen('jastip:contact-map:dead'),0);
});
test('retry exhaustion preserves order in dead queue',async()=>{
 const h=loadWorker({fetch:async()=>response('ERROR: QUEUE BUSY')});await h.redis.lPush('jastip:queue',JSON.stringify({...base,bridgeRetry:20}));h.hooks.worker();await settle();await settle();assert.equal(await h.redis.lLen('jastip:dead'),1);assert.equal(await h.redis.lLen('jastip:processing'),0);
});
test('request timeout remains retryable',async()=>{const h=loadWorker({fetch:async()=>{const err=new Error('aborted');err.name='AbortError';throw err;}});await assert.rejects(()=>h.hooks.sendJobToAppsScript(base),e=>/timeout/.test(e.message)&&e.retryable!==false);});
