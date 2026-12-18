import assert from 'node:assert/strict';
import http from 'node:http';
import { createDelegateTools, buildDelegatePayload, DelegateSession } from './lib/contract-unit.mjs';
// Fake protocol runtime: consumes a delegated tool call, forwards only explicit host tool results.
let messages=[],replied=[],payloads=[];
const server=http.createServer(async(req,res)=>{
 const chunks=[];for await(const c of req)chunks.push(c);const raw=Buffer.concat(chunks).toString();const body=raw?JSON.parse(raw):{};
 res.setHeader('Content-Type','application/json');
 if(req.method==='POST'&&req.url==='/session'){return res.end(JSON.stringify({id:'test-session'}));}
 if(req.method==='POST'&&req.url==='/session/test-session/message'){
  messages.push(body);
  return res.end(JSON.stringify({info:{tokens:{input:30,output:10}},parts:[{type:'tool',tool:'read',callID:'c1',state:{status:'completed',output:'host result'}},{type:'text',text:'host result received'}]}));
 }
 if(req.method==='GET'&&req.url==='/permission'){ console.error('GET perm',replied.length); return res.end(JSON.stringify([
  {id:'p1',permission:'read',method:'GET',url:'/verify',tool:{name:'read',callID:'c1',input:{path:'allowed'}},input:{path:'allowed'}},
  {id:'p2',permission:'bash',tool:{name:'bash'},input:{cmd:'forbidden'}}
 ]));}
 if(req.method==='POST'&&req.url.startsWith('/permission/')){replied.push(body);return res.end('{}');}
 if(req.method==='DELETE'||req.url.endsWith('/abort'))return res.end('{}');
 res.statusCode=404;res.end('{}');
});
await new Promise(r=>server.listen(0,'127.0.0.1',r));const port=server.address().port;
try{
 let calls=[];
 const callback=async(args)=>{calls.push(args);return {type:'text',text:'hello from host'};};
 const hostTools=[{name:'read',description:'read',parameters:{type:'object'},call:callback}];
 const tools=createDelegateTools(hostTools);
 const ses=new DelegateSession('http://127.0.0.1:'+port,'x',{log:console.error});
 const payload=buildDelegatePayload({model:'m',tools},{messages:[{role:'user',content:'hi'}]}); const result=await ses.completeTurn(payload,undefined,['read']);
 
  assert.deepEqual(calls,[]);
 console.log('REPLIES',JSON.stringify(replied),'pending?');

 assert.match(replied.find(x=>x.reply==='reject')?.message ?? '', /DSH_TOOL_REQUEST/);
 await new Promise(resolve=>{const start=Date.now();const t=setInterval(()=>{if(replied.length>=2||Date.now()-start>2000){clearInterval(t);resolve();}},10);}); console.log('REPLIES',JSON.stringify(replied));
 assert.equal(result.parts.some(x=>x.type==='text'&&x.text==='host result received'),true);
 assert.equal(result.parts[0].tool,'read'); assert.ok(result.parts[0].text.includes('host result'));
 assert.deepEqual(messages.at(-1).tools.map(t=>t.function.name),['read']);
 const ses2=new DelegateSession('http://127.0.0.1:'+port,'x'); let rejected=false; try{await ses2.completeTurn({...payload,parts:[{type:'text',text:'bypass'}]},undefined,[]);}catch(e){rejected=e.code==='native_tool_activity';} assert.equal(rejected,true);
 
 console.log('isolated host-mediated tool contract: PASS');
} finally {server.close();}


// --- no-conclusion nudging: same session, retry until a conclusive part appears ---
async function nudgeCase(partsByAttempt, tools) {
  const server = http.createServer(async (req, res) => {
    let body = ''; for await (const chunk of req) body += chunk;
    const reply = (obj) => { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(obj)); };
    if (req.method === 'POST' && req.url === '/session') return reply({ id: 'nudge-session' });
    if (req.method === 'GET' && req.url === '/permission') return reply([]);
    if (req.method === 'POST' && req.url === '/session/nudge-session/message') {
      const idx = messageAttempts++;
      return reply({ info: { tokens: { input: 1, output: 1 }, finish: 'stop' }, parts: partsByAttempt[idx] ?? partsByAttempt.at(-1) });
    }
    if (req.method === 'POST' && req.url === '/session/nudge-session/abort') return reply({ ok: true });
    if (req.method === 'DELETE' && req.url === '/session/nudge-session') return reply({ ok: true });
    reply({ ok: true });
  });
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  let messageAttempts = 0;
  try {
    const ses = new DelegateSession('http://127.0.0.1:' + port, 'x', { log: () => {} });
    const payload = buildDelegatePayload({ model: 'm', tools }, { messages: [{ role: 'user', content: 'hi' }] });
    return await ses.completeTurn(payload, undefined, tools);
  } finally { await new Promise(r => server.close(r)); }
}
const nudgeSuccess = await nudgeCase([
  [{ type: 'reasoning', text: '只思考一下' }],
  [{ type: 'text', text: '这是最终答案' }]
], []);
assert.equal(nudgeSuccess.parts.some(p => p.type === 'text' && p.text.includes('这是最终答案')), true);
const nudgeFail = await nudgeCase([
  [{ type: 'reasoning', text: '想一下' }],
  [{ type: 'reasoning', text: '再想一下' }],
  [{ type: 'reasoning', text: '还想' }]
], []).then(() => null, e => e);
assert.equal(nudgeFail?.code, 'no_conclusion');
console.log('conclusion nudging: PASS');
