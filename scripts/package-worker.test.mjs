import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile,writeFile } from "node:fs/promises";
import { join } from "node:path";
import { client, nextPlan, once, verifyFile } from "./package-worker.mjs";

const file = {name:"sample.zip",size:3,sha256:createHash("sha256").update("abc").digest("hex"),url:"https://files.example.org/sample.zip"};
const config={api:"https://api.example.org",project:"project_sample",repository:"example/tool",
  origins:["https://files.example.org"],firstVersion:"2.0.0",targets:["linux-x64"],recipe:[process.execPath],target:"publish"};
const release={revision:"a".repeat(40),repository:config.repository,version:"2.0.0",jobs:[
  {target:"linux-x64",state:"succeeded",artifacts:[file]},
  {target:"publish",state:"running"}]};
test("watch skips seen or active commits, increments an immutable version",()=>{
  assert.equal(nextPlan(config,null,release.revision).version,"2.0.0");
  assert.equal(nextPlan(config,release,"b".repeat(40)),undefined);
  assert.equal(nextPlan(config,{...release,state:"published"},release.revision),undefined);
  assert.equal(nextPlan(config,{...release,state:"published"},"b".repeat(40)).version,"2.0.1");
});
test("exact HTTPS origins, redirect rejection, hash and length verification",async()=>{
  const get=async (_,options)=>{assert.equal(options.redirect,"error");return new Response("abc")};
  await verifyFile(file,config.origins,null,undefined,get);
  for(const overrides of [{size:2},{sha256:"f".repeat(64)},{name:"../sample.zip"},{url:"https://other.example.org/sample.zip"}]){
    await assert.rejects(verifyFile({...file,...overrides},config.origins,null,undefined,get));
  }
  assert.throws(()=>client({...config,api:"http://api.example.org"},"fake"));
});
test("publisher receives validated inputs without lease and reports verified output",async()=>{
  const events=[];
  const api=async(path,body)=>{
    assert.equal(path,"/worker");events.push(body.action);
    if(body.action==="claim")return {lease:"local-only",release};
    assert.equal(body.lease,"local-only");
  };
  const run=async(_,cwd)=>{
    const job=JSON.parse(await readFile(join(cwd,"job.json")));
    assert.equal(job.lease,undefined);assert.equal(job.revision,release.revision);
    assert.equal(await readFile(join(cwd,"inputs",file.name),"utf8"),"abc");
    await writeFile(join(cwd,"artifacts.json"),JSON.stringify([file]));
  };
  const verify=(a,o,d,s)=>verifyFile(a,o,d,s,async()=>new Response("abc"));
  await once(config,api,run,async()=>{},verify);
  assert.deepEqual(events,["claim","heartbeat","heartbeat","complete"]);
  await assert.rejects(once(config,api,run,async()=>{},async()=>{throw new Error("bad input")}));
  assert.deepEqual(events.slice(-3),["claim","heartbeat","fail"]);
});
