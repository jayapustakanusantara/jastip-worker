const fs = require('node:fs');
const vm = require('node:vm');
class FakeRedis {
 constructor(){this.values=new Map();this.lists=new Map();this.sets=new Map();this.sorted=new Map();this.isReady=true;}
 on(){} duplicate(){return this;}
 async set(k,v,o={}){if(o.NX&&this.values.has(k))return null;this.values.set(k,String(v));return 'OK';}
 async get(k){return this.values.get(k)||null;} async exists(k){return +this.values.has(k);} async del(k){return +this.values.delete(k);} async expire(){return 1;}
 async rPush(k,v){const l=this.lists.get(k)||[];l.push(...(Array.isArray(v)?v:[v]).map(String));this.lists.set(k,l);return l.length;}
 async lPush(k,v){const l=this.lists.get(k)||[];l.unshift(String(v));this.lists.set(k,l);return l.length;}
 async lRem(k,n,v){const l=this.lists.get(k)||[];const i=l.indexOf(v);if(i<0)return 0;l.splice(i,1);return 1;}
 async lLen(k){return (this.lists.get(k)||[]).length;}
 async lRange(k,a,b){const l=this.lists.get(k)||[];return l.slice(a,b===-1?undefined:b+1);}
 async lTrim(k,a,b){this.lists.set(k,await this.lRange(k,a,b));}
 async rPopLPush(k,d){const v=(this.lists.get(k)||[]).pop();if(v!==undefined){await this.lPush(d,v);return v;}return null;}
 async brPopLPush(k,d){return await this.rPopLPush(k,d)||new Promise(()=>{});}
 async blPop(k){const l=this.lists.get(k)||[];return l.length?{key:k,element:l.shift()}:new Promise(()=>{});}
 async sAdd(k,v){const s=this.sets.get(k)||new Set();s.add(v);this.sets.set(k,s);return 1;}async sRem(k,v){return +!!this.sets.get(k)?.delete(v);}async sMembers(k){return [...(this.sets.get(k)||[])];}
 async zAdd(k,{score,value}){const z=this.sorted.get(k)||new Map();z.set(value,score);this.sorted.set(k,z);return 1;}
 async zRem(k,v){return +!!this.sorted.get(k)?.delete(v);}async zScore(k,v){return this.sorted.get(k)?.get(v)??null;}
 async zRangeByScore(k,a,b){return [...(this.sorted.get(k)||[])].filter(([,s])=>s>=a&&s<=b).map(([v])=>v);}
 multi(){const ops=[];const chain={exec:async()=>{const r=[];for(const [method,args]of ops)r.push(await this[method](...args));return r;}};for(const method of ['rPush','lPush','lRem','del'])chain[method]=(...args)=>{ops.push([method,args]);return chain;};return chain;}
 async eval(lua,{keys,arguments:a}){
   if(lua.includes('ZRANGEBYSCORE')){const jobs=(await this.zRangeByScore(keys[0],0,+a[0])).slice(0,25);for(const j of jobs){await this.zRem(keys[0],j);await this.rPush(keys[1],j);}return jobs.length;}
   if(lua.includes('LPOS')){if(!(await this.lRange(keys[0],0,-1)).includes(a[0]))return 0;await this.lPush(keys[1],a[1]);await this.lRem(keys[0],1,a[0]);return 1;}
   const removed=await this.lRem(keys[0],1,a[0]);if(removed){if(lua.includes('ZADD'))await this.zAdd(keys[1],{score:+a[2],value:a[1]});else await this.lPush(keys[1],a[1]);}return removed;
 }
}
function loadWorker({redis=new FakeRedis(),fetch=async()=>({ok:true,status:200,text:async()=> 'ACCEPTED'}),env={}}={}){
 const routes=new Map();const app={use(){},post:(p,h)=>routes.set('POST '+p,h),get:(p,h)=>routes.set('GET '+p,h)};
 const express=()=>app;express.json=()=>()=>{};
 const fakeRequire=n=>n==='express'?express:n==='redis'?{createClient:()=>redis}:require(n);
 let source=fs.readFileSync(require.resolve('../index.js'),'utf8');
 source=source.replace(/start\(\)\.catch\(\(err\) => \{\n  console\.error\("START ERROR:", err\);\n  process\.exit\(1\);\n\}\);/,'');
 const context={require:fakeRequire,console:{log(){},error(){},warn(){}},process:{env:{APPS_SCRIPT_URL:'https://apps.test/exec',WORKER_SECRET:'test-only-worker-secret',EVOLUTION_API_URL:'https://evolution.test',EVOLUTION_API_KEY:'test-only-key',REACTION_SYNC_SECRET:'test-only-reaction',BMA_ALLOCATION_REACTION_ENABLED:'true',...env}},Buffer,URL,AbortController,setTimeout:(fn,ms)=>{const t=setTimeout(fn,ms);t.unref();return t;},clearTimeout,setInterval,clearInterval};
 vm.createContext(context);vm.runInContext(source,context,{filename:'index.js'});
 // Functions are exported only by the test VM, never by the production server.
 const hooks=vm.runInContext('({sendJobToAppsScript,sendContactMappingsToAppsScript_,worker,contactMapWorker,scheduleSheetRetry_,sheetRetryDispatcher_,enqueueInitialReaction_,initialReactionWorker,recoverPendingInitialReactions_,deletedOrderKey,reactionKeyCacheName,sendReaction,processAllocationReaction_,cacheReactionKey})',context);
 context.fetch=fetch;
 return {hooks,redis,routes,context};
}
module.exports={loadWorker,FakeRedis};
