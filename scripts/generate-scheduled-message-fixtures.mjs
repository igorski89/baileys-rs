// Run upstream 7.2.4's scheduled-message helpers (Utils/scheduled-messages.ts, copied into the
// tree of scripts/oracle-tree.sh) on synthetic stanzas, reveal keys and conditional reveal messages.
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
import {createCipheriv} from 'node:crypto'
const upstream=resolve(process.argv[2]??'../Baileys'),require=createRequire(resolve('.cache/fixture-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-scheduled-'))
try{
 const protoSource=(await readFile(join(upstream,'WAProto/index.js'),'utf8')).replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href));await writeFile(join(temp,'proto.mjs'),protoSource)
 const crypto=await readFile(join(upstream,'src/Utils/crypto.ts'),'utf8'),slice=(s,from,to)=>{const a=s.indexOf(from),b=s.indexOf(to,a);if(a<0||b<0)throw Error('slice not found: '+from);return s.slice(a,b)}
 const gcm=slice(crypto,'export function aesEncryptGCM','export function aesEncryptCTR')
 const binary=await readFile(join(upstream,'src/WABinary/generic-utils.ts'),'utf8'),children=slice(binary,'const indexCache','export const getAllBinaryNodeChildren')
 let scheduled=await readFile(join(upstream,'src/Utils/scheduled-messages.ts'),'utf8')
 scheduled=scheduled.replace(/^import[^\n]*\n/gm,'')
 await writeFile(join(temp,'scheduled.mjs'),`import {proto} from './proto.mjs';import {createCipheriv,createDecipheriv,randomBytes,randomUUID} from 'node:crypto';const GCM_TAG_LENGTH=16,jidNormalizedUser=j=>j,normalizeMessageContent=m=>m;`+stripTypeScriptTypes(gcm+children+scheduled))
 const s=await import(pathToFileURL(join(temp,'scheduled.mjs'))),{proto}=await import(pathToFileURL(join(temp,'proto.mjs')))
 const hex=b=>Buffer.from(b).toString('hex'),bytes=(n,f)=>Buffer.alloc(n,f)
 const node=(tag,attrs={},content)=>({tag,attrs,...(content===undefined?{}:{content})}),json=n=>({tag:n.tag,attrs:n.attrs,...(n.content===undefined?{}:{content:Array.isArray(n.content)?n.content.map(json):{hex:hex(n.content)}})})
 const key32=bytes(32,7)
 const meta=[
  node('message',{}),
  node('message',{},[node('meta',{type:'other'},[node('key',{rkid:'R'},key32)])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{rkid:'R'},key32)])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{rkid:'R'},bytes(31,7))])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{rkid:'R'},bytes(33,7))])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'-5'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'abc'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1.5'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'9007199254740993'},[node('key',{rkid:'R'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'},[node('key',{rkid:''})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'1800000000'})]),
  node('message',{},[node('meta',{type:'other'}),node('meta',{type:'scheduled_message',st:'7'},[node('key',{rkid:'S'},key32)])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'7'},[node('key',{})]),node('meta',{type:'scheduled_message',st:'8'},[node('key',{rkid:'T'})])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:'7'},[node('other',{rkid:'X'}),node('key',{rkid:'U'},key32)])]),
  node('message',{},[node('meta',{type:'scheduled_message',st:' 12 '},[node('key',{rkid:'R'})])])
 ].map(stanza=>{const r=s.parseScheduledMessageMeta(stanza);return {stanza:json(stanza),result:r?{...r,...(r.revealKey?{revealKey:{hex:hex(r.revealKey)}}:{})}:null}})
 const b64=Buffer.from(key32).toString('base64'),url=b64.replace(/\+/g,'-').replace(/\//g,'_')
 const special=Buffer.from(Array.from({length:32},(_,i)=>250-i)),specialUrl=special.toString('base64').replace(/\+/g,'-').replace(/\//g,'_')
 const rk=[b64,url,url.replace(/=+$/,''),specialUrl,specialUrl.replace(/=+$/,''),special.toString('base64'),'',Buffer.alloc(31,1).toString('base64'),Buffer.alloc(33,1).toString('base64'),'not base64!',null,5].map(value=>{const r=s.decodeScheduledMessageRevealKey(value);return {value,result:r?{hex:hex(r)}:null}})
 const encrypt=(inner,{key=key32,iv=bytes(12,3)}={})=>{const c=createCipheriv('aes-256-gcm',key,iv);c.setAAD(Buffer.alloc(0));return {encIv:iv,encPayload:Buffer.concat([c.update(proto.Message.encode(inner).finish()),c.final(),c.getAuthTag()])}}
 const secretA=bytes(32,0xa),secretB=bytes(32,0xb)
 const inners=[
  {conversation:'hello'},
  {extendedTextMessage:{text:'hi'},messageContextInfo:{messageSecret:secretA}},
  {associatedChildMessage:{message:{conversation:'child',messageContextInfo:{messageSecret:secretB}}},messageContextInfo:{messageSecret:secretA}},
  {associatedChildMessage:{message:{conversation:'child',messageContextInfo:{messageSecret:secretB}}}},
  {associatedChildMessage:{message:{imageMessage:{caption:'c'}}},messageContextInfo:{deviceListMetadataVersion:2}},
  {associatedChildMessage:{},messageContextInfo:{messageSecret:secretA}},
  {messageContextInfo:{deviceListMetadataVersion:2},conversation:'meta'}
 ]
 const decrypt=[]
 const run=(message,revealKey,outer,label)=>{let output,error;try{output=hex(proto.Message.encode(s.decryptConditionalRevealMessage(message,revealKey,outer)).finish())}catch(e){error=e.message}decrypt.push({label,message:{encIv:message.encIv?{hex:hex(message.encIv)}:null,encPayload:message.encPayload?{hex:hex(message.encPayload)}:null},revealKey:{hex:hex(revealKey)},outerMessageSecret:outer?{hex:hex(outer)}:null,output,error})}
 inners.forEach((inner,i)=>{const m=encrypt(inner);for(const outer of [undefined,secretB,Buffer.alloc(0)])run(m,key32,outer,`inner ${i}`)})
 const m=encrypt({conversation:'x'})
 run({encPayload:m.encPayload},key32,undefined,'no iv')
 run({encIv:m.encIv},key32,undefined,'no payload')
 run({encIv:m.encIv,encPayload:Buffer.alloc(0)},key32,undefined,'empty payload')
 run(m,bytes(31,7),undefined,'short key')
 run({encIv:bytes(16,3),encPayload:m.encPayload},key32,undefined,'long iv')
 run(m,bytes(32,8),undefined,'wrong key')
 const tampered=Buffer.from(m.encPayload);tampered[0]^=1;run({encIv:m.encIv,encPayload:tampered},key32,undefined,'tampered')
 const c=createCipheriv('aes-256-gcm',key32,bytes(12,3));c.setAAD(Buffer.alloc(0));run({encIv:bytes(12,3),encPayload:Buffer.concat([c.update(Buffer.from([0xff,0xff,0xff])),c.final(),c.getAuthTag()])},key32,undefined,'not a message')
 const keys={pending:s.pendingScheduledMessageCacheKey('R'),orphan:s.orphanRevealKeyCacheKey('R'),cancelled:s.cancelledScheduledMessageCacheKey('R'),retention:s.SCHEDULED_MESSAGE_RETENTION_SECONDS}
 await writeFile('tests/fixtures/scheduled_messages.json',JSON.stringify({meta,rk,decrypt,keys},null,2)+'\n')
 console.log(`Generated ${meta.length} meta, ${rk.length} reveal key and ${decrypt.length} decrypt cases`)
}finally{await rm(temp,{recursive:true,force:true})}
