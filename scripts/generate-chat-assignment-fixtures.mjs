// WhatsApp Business chat assignment (roadmap track 10, upstream #3110), from a
// built, runnable upstream 7.3.1 checkout (`pnpm install && pnpm build`, so
// packages/baileys/lib exists). crypto.randomBytes gives 0x07 bytes and
// Date.now a fixed time, so every run writes the same file.
//   units:     Utils/chat-assignment.js on its own: chatJid, agentIdOf,
//              describeAgent, parseAssignment, assignedAgent, assignedChats,
//              missingAfterSnapshot and applyAssignments (seeded random runs
//              over a small world), plus processSyncAction's branch for them;
//   buffer:    Utils/event-buffer.js with assignment events between buffered
//              ones;
//   scenarios: makeChatsSocket with Socket/socket.js replaced by a stub, as
//              upstream's own __tests__/Socket/chat-assignment.test.ts does
//              (every test of it is here, plus a few more). Each IQ is
//              recorded with the page served for it, each uploaded patch
//              decoded, and after every step the stored directory, the
//              agent.update and chat-assignment.update events (after a
//              flush) and the step's result or error. `level: "sync"`
//              scenarios need a store or lookup fault, or an external
//              snapshot, and are replayed below the socket.
//   node scripts/generate-chat-assignment-fixtures.mjs <upstream 7.3.1 checkout>
import {registerHooks,syncBuiltinESMExports} from 'node:module'
import crypto from 'node:crypto'
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {EventEmitter} from 'node:events'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const root=resolve(process.argv[2]??'../Baileys'),libDir=resolve(root,'packages/baileys/lib')
const lib=p=>pathToFileURL(resolve(libDir,p)).href
const NOW=1700000000000;Date.now=()=>NOW
crypto.randomBytes=n=>Buffer.alloc(n,7);syncBuiltinESMExports()
const temp=await mkdtemp(join(tmpdir(),'baileys-chat-assignment-'))
const stub=join(temp,'socket-stub.mjs')
await writeFile(stub,'export const makeSocket = () => globalThis.__chatAssignmentSocket\n')
registerHooks({resolve(specifier,context,next){
 if(specifier==='./socket.js'&&context.parentURL?.endsWith('/Socket/chats.js'))return {url:pathToFileURL(stub).href,shortCircuit:true}
 return next(specifier,context)}})
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const A=await import(lib('Utils/chat-assignment.js'))
const {makeChatsSocket}=await import(lib('Socket/chats.js'))
const {DEFAULT_CONNECTION_CONFIG}=await import(lib('Defaults/index.js'))
const {makeEventBuffer}=await import(lib('Utils/event-buffer.js'))
const {decodeSyncdMutations,encodeSyncdPatch,newLTHashState,processSyncAction}=await import(lib('Utils/chat-utils.js'))
const {applyAppStatePage}=await import(lib('Utils/app-state.js'))
const {hmacSign}=await import(lib('Utils/crypto.js'))
const {getMediaKeys}=await import(lib('Utils/messages-media.js'))
const {useMultiFileAuthState}=await import(lib('Utils/use-multi-file-auth-state.js'))
const {getBinaryNodeChild}=await import(lib('WABinary/index.js'))
const hex=b=>Buffer.from(b).toString('hex')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const err=e=>({error:e?.message??String(e),status:e?.output?.statusCode??null})
const {SET,REMOVE}=proto.SyncdMutation.SyncdOperation

// ---- the world
const keyId=Buffer.from('fixture').toString('base64'),key={keyData:Buffer.alloc(32,7)}
const ME={id:'123456789:2@s.whatsapp.net',name:'Store'}
const PN='5511999000001@s.whatsapp.net',LID='800@lid',PN_DEVICE='5511999000001:0@s.whatsapp.net'
const action=value=>hex(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(value)).finish())
// Plain JSON for a stored directory or state.
const directory=d=>d===undefined?null:JSON.parse(JSON.stringify(d))
const stateJson=s=>s?{version:s.version,hash:hex(s.hash),macs:Object.fromEntries(Object.entries(s.indexValueMap).map(([k,v])=>[k,hex(v.valueMac)])),chatAssignments:directory(s.chatAssignments)}:null

// ---- units
const units={}
units.chatJid=['800@lid','800:3@lid','5511999000001:4@s.whatsapp.net','5511999000001@c.us','120363000000000001@g.us','a_1:b@lid','a:b:c@lid',' 800@lid','800@ lid','800 @lid','800@lid ','@lid','800@','800@@lid','8@0@lid','nojid','',':2@lid','_3@lid','x_@s.whatsapp.net','status@broadcast','1@newsletter','\u00a0800@lid','800@l\tid','123@hosted','123:2@hosted.lid','\ufeff800@lid','\u0085800@lid','800@\u2028lid','800@lid\u3000']
 .map(jid=>({jid,result:A.chatJid(jid)??null}))
units.agentIdOf=['desk','',' ','\t\n','\u00a0','\ufeff',' desk ','0','\u0085','\u2028','\u3000','\u180e']
 .map(id=>{try{return {id,result:A.agentIdOf(id)}}catch(e){return {id,...err(e)}}})
const mes=[null,{id:'123456789:2@s.whatsapp.net',name:'Store'},{id:'123456789@s.whatsapp.net',verifiedName:'Verified'},{id:'123456789:0@s.whatsapp.net',name:'',verifiedName:''},{id:'123456789:x@s.whatsapp.net',name:'N'},{id:'nojid',name:'N'},{id:'123456789:02@s.whatsapp.net'},{id:'123456789:@s.whatsapp.net',name:'E'},{id:'800:2@lid',name:'L',verifiedName:'V'}]
const stored=[{id:'a',name:'a',deviceId:0,deleted:false},{id:'b',name:'Desk',deviceId:2,deleted:true},{id:'c',name:'',deviceId:-1,deleted:false},{id:'d',name:'D',deviceId:0,deleted:false}]
units.describeAgent=[]
for(const me of mes)for(const agent of stored)units.describeAgent.push({agent,me,result:A.describeAgent(agent,me??undefined)})
// Actions as bytes; `null` value: no SyncActionValue at all.
const values=[
 {agentAction:{name:'Desk',deviceId:2,isDeleted:false}},{agentAction:{name:'Desk',deviceId:0}},{agentAction:{name:'Desk'}},{agentAction:{deviceId:3,isDeleted:true}},{agentAction:{}},
 {chatAssignment:{deviceAgentId:'a'}},{chatAssignment:{deviceAgentId:''}},{chatAssignment:{}},{muteAction:{muted:true}},{},null,
 {agentAction:{name:'X',deviceId:-5},chatAssignment:{deviceAgentId:'z'}}]
const indexes=[['deviceAgent','a'],['deviceAgent',''],['deviceAgent','a','x'],['deviceAgent'],['agentChatAssignment',LID],['agentChatAssignment',PN],['agentChatAssignment','5511999000001:3@s.whatsapp.net'],['agentChatAssignment','bad'],['agentChatAssignment','x@c.us'],['agentChatAssignment','120363000000000001@g.us'],['agentChatAssignment',''],['mute',LID],['deviceAgent',5],[null,'a']]
const decodeValue=v=>v===null?undefined:proto.SyncActionValue.decode(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(v)).finish())
const mutation=(index,value,operation)=>({index,operation,syncAction:{value:decodeValue(value)}})
units.parseAssignment=[]
for(const index of indexes)for(const value of values)for(const operation of [SET,REMOVE])for(const me of [null,ME]){
 const r=A.parseAssignment(mutation(index,value,operation),me??undefined)
 units.parseAssignment.push({index,action:value===null?null:action(value),operation,me,result:r??null})
}
// A mapping as the LID store would answer: `lids` PN→LID, `pns` LID→PN (device form), or a failure.
const mapping=m=>({getLIDForPN:async(jid,o)=>{if(o?.useUSync!==false)throw Error('USync');if(m.fail==='lid')throw Error('store offline');return m.lids?.[jid]??null},getPNForLID:async jid=>{if(m.fail==='pn'||m.fail==='lid')throw Error('store offline');return m.pns?.[jid]??null}})
const mappings=[{},{lids:{[PN]:'800:0@lid'},pns:{[LID]:PN_DEVICE}},{lids:{[PN]:LID}},{pns:{[LID]:PN_DEVICE}},{lids:{[PN]:''},pns:{[LID]:'nojid'}},{lids:{[PN]:LID},pns:{[LID]:PN_DEVICE},fail:'pn'},{fail:'lid'}]
const chatOrders=[{},{[PN]:'a'},{[LID]:'a'},{[PN]:'a',[LID]:'b'},{[LID]:'b',[PN]:'a'},{[PN]:'',[LID]:'a'},{[LID]:'a',[PN]:''},{'x@g.us':'a',[LID]:'a',[PN]:'a'},{[PN]:'a','5511999000002@s.whatsapp.net':'a'}]
units.lookups=[]
for(const m of mappings)for(const chats of chatOrders){
 const out={mapping:m,chats:Object.entries(chats),agent:{},chatsOf:{}}
 for(const jid of [PN,LID,'x@g.us','5511999000002@s.whatsapp.net']){try{out.agent[jid]=(await A.assignedAgent(chats,jid,mapping(m)))??null}catch(e){out.agent[jid]=err(e)}}
 for(const id of ['a','b','']){try{out.chatsOf[id]=await A.assignedChats(chats,id,mapping(m))}catch(e){out.chatsOf[id]=err(e)}}
 units.lookups.push(out)
}
// Seeded runs of applyAssignments and missingAfterSnapshot.
let seed=0x2545f491;const rand=n=>{seed^=seed<<13;seed>>>=0;seed^=seed>>>17;seed^=seed<<5;seed>>>=0;return seed%n}
const pick=a=>a[rand(a.length)]
const jids=[PN,LID,'5511999000002@s.whatsapp.net','801@lid','120363000000000001@g.us','x@c.us','5511999000001:5@s.whatsapp.net','bad','1@hosted.lid','2@hosted']
const agentIds=['a','b','c']
const randomMutation=()=>{
 const r=rand(10),op=rand(5)===0?REMOVE:SET
 if(r<4){const v=pick([{agentAction:{name:pick(['A','B','']),deviceId:pick([0,2,3,-1]),isDeleted:rand(4)===0}},{agentAction:{name:'N'}},{agentAction:{}},null]);return {index:['deviceAgent',pick(agentIds)],value:v,operation:op}}
 if(r<9){const v=pick([{chatAssignment:{deviceAgentId:pick(agentIds)}},{chatAssignment:{deviceAgentId:pick(agentIds)}},{chatAssignment:{deviceAgentId:''}},{chatAssignment:{}},null]);return {index:['agentChatAssignment',pick(jids)],value:v,operation:op}}
 return {index:pick([['deviceAgent'],['agentChatAssignment',PN,'x'],['deviceAgent','']]),value:{agentAction:{name:'Z'}},operation:op}
}
const randomDirectory=()=>{
 if(rand(3)===0)return undefined
 const agents=[];for(const id of agentIds)if(rand(2))agents.push({id,name:id.toUpperCase(),deviceId:pick([0,1,2,-1]),deleted:rand(5)===0})
 const chats={};for(let i=rand(5);i>0;i--){const j=pick(jids.slice(0,4));delete chats[j];chats[j]=pick([...agentIds,''])}
 return {complete:rand(2)===1,agents,chats}
}
units.apply=[]
for(let i=0;i<400;i++){
 const previous=randomDirectory(),m=pick(mappings.slice(0,5)),me=pick([undefined,ME,{id:'123456789@s.whatsapp.net',name:'Primary'}])
 const muts=Array.from({length:1+rand(8)},randomMutation),historical=rand(3)===0?rand(muts.length+1):0
 const input=muts.map(x=>mutation(x.index,x.value,x.operation))
 const out={previous:directory(previous),mapping:m,me:me??null,historical,mutations:muts.map(x=>({index:x.index,action:x.value===null?null:action(x.value),operation:x.operation}))}
 try{const r=await A.applyAssignments(previous,input,mapping(m),me,historical);out.result={agents:r.agents,chats:Object.entries(r.chats),updates:r.updates}}catch(e){out.result=err(e)}
 units.apply.push(out)
}
units.missing=[]
for(let i=0;i<600;i++){
 const previous=randomDirectory(),next=rand(6)===0?undefined:rand(3)===0?{complete:true,agents:[],chats:{}}:(randomDirectory()??{complete:true,agents:[],chats:{}}),m=pick(mappings),me=pick([undefined,ME])
 const updates=Array.from({length:rand(4)},()=>rand(2)?{jid:pick(jids.slice(0,4)),agentId:pick(agentIds)}:{...A.describeAgent({id:pick(agentIds),name:'',deviceId:1,deleted:false}),removed:false})
 const r=await A.missingAfterSnapshot(previous,next,updates,mapping(m),me)
 units.missing.push({previous:directory(previous),next:directory(next),updates,mapping:m,me:me??null,result:r})
}
// processSyncAction's branch for the two indexes (upstream's last test, widened).
units.processSyncAction=[]
for(const index of [['deviceAgent','a'],['agentChatAssignment',LID],['agentChatAssignment','bad'],['deviceAgent','a','x']])for(const value of [{agentAction:{name:'Desk',deviceId:2}},{chatAssignment:{deviceAgentId:'a'}},{chatAssignment:{deviceAgentId:''}},{}])for(const operation of [SET,REMOVE]){
 const events=[],ev={emit:(event,data)=>{events.push({event,data});return true}}
 processSyncAction(mutation(index,value,operation),ev,ME)
 units.processSyncAction.push({index,action:action(value),operation,events})
}

// chatModificationToAppPatch for an assignment.
const {chatModificationToAppPatch}=await import(lib('Utils/chat-utils.js'))
units.patch=[]
for(const jid of [LID,'800:3@lid',PN,'5511999000001:2@c.us','120363000000000001@g.us','801_1:2@lid'])for(const agentId of ['a',''])
 {const p=chatModificationToAppPatch({chatAssignment:{agentId}},jid);units.patch.push({jid,agentId,type:p.type,index:p.index,apiVersion:p.apiVersion,operation:p.operation,action:action(p.syncAction)})}

// ---- the event buffer
const BUFFER=[
 [['buffer'],['emit','agent.update',{id:'a',name:'A',deviceId:2,deleted:false,isMe:true,removed:false}],['emit','chats.update',[{id:LID,pinned:1}]],['emit','chat-assignment.update',{jid:LID,agentId:'a'}],['emit','chat-assignment.update',{jid:LID,agentId:''}],['flush'],['flush']],
 [['emit','chat-assignment.update',{jid:PN,agentId:'b'}],['buffer'],['emit','chat-assignment.update',{jid:PN,agentId:'c'}],['destroy'],['flush']],
 [['buffer'],['emit','chat-assignment.update',{jid:LID,agentId:'a'}],['flush'],['buffer'],['emit','contacts.upsert',[{id:PN,name:'P'}]],['flush']],
 // destroy drops what it held, also for a later flush (it also drops the listeners, so listen again)
 [['buffer'],['emit','chat-assignment.update',{jid:LID,agentId:'a'}],['emit','chats.update',[{id:LID,pinned:1}]],['destroy'],['listen'],['buffer'],['emit','agent.update',{id:'a',name:'A',deviceId:2,deleted:false,isMe:true,removed:false}],['flush']],
 [['buffer'],['buffer'],['emit','chat-assignment.update',{jid:LID,agentId:'a'}],['emit','contacts.update',[{id:PN,notify:'P'}]],['emit','agent.update',{id:'a',name:'A',deviceId:0,deleted:true,isMe:false,removed:false}],['flush']],
]
const buffer=[]
for(const ops of BUFFER){
 const ev=makeEventBuffer(silent),steps=[];let out=[]
 ev.on('event',map=>out.push(map))
 for(const [op,...args] of ops){out=[]
  let result=null
  if(op==='buffer')ev.buffer();else if(op==='flush')result=ev.flush();else if(op==='destroy')ev.destroy();else if(op==='listen')ev.on('event',map=>out.push(map));else ev.emit(args[0],args[1])
  steps.push({op,event:args[0]??null,data:args[1]??null,result,emitted:out})
 }
 ev.destroy();buffer.push(steps)
}

// ---- socket scenarios, the harness of upstream's test
const agent=(id,deviceId,isDeleted=false)=>({type:'regular',apiVersion:7,operation:SET,index:['deviceAgent',id],syncAction:{agentAction:{name:id,deviceId,isDeleted}}})
const assign=(deviceAgentId,jid=LID)=>({type:'regular',apiVersion:7,operation:SET,index:['agentChatAssignment',jid],syncAction:{chatAssignment:{deviceAgentId}}})
async function encode(actions,initial=newLTHashState()){
 let state=initial;const patches=[]
 for(const a of actions){const next=await encodeSyncdPatch(a,keyId,state,async()=>key);state=next.state;patches.push({...next.patch,version:{version:state.version}})}
 return {patches,state}
}
let snapshots={}
async function snapshotPage(patches){
 const {version,keyId:id,snapshotMac:mac}=patches.at(-1)
 const records=patches.flatMap(({mutations})=>mutations?.flatMap(m=>m.record?[m.record]:[])??[])
 const mediaKey=Buffer.alloc(32,9),{cipherKey,iv,macKey}=await getMediaKeys(mediaKey,'md-app-state')
 const plain=proto.SyncdSnapshot.encode({version,keyId:id,mac,records}).finish()
 const cipher=crypto.createCipheriv('aes-256-cbc',cipherKey,iv),enc=Buffer.concat([cipher.update(plain),cipher.final()])
 const body=Buffer.concat([enc,hmacSign(Buffer.concat([iv,enc]),macKey).subarray(0,10)])
 const path=`/snapshot/${Object.keys(snapshots).length}`
 snapshots[path]={plain:hex(plain),body}
 return {patches:[],snapshot:proto.ExternalBlobReference.encode({mediaKey,directPath:path}).finish()}
}
globalThis.fetch=async url=>{const found=Object.entries(snapshots).find(([path])=>String(url).includes(path));if(!found)throw Error('no snapshot at '+url);return new Response(new Uint8Array(found[1].body))}
const summary=patch=>({version:Number(patch.version?.version??0),keyId:hex(patch.keyId?.id??[]),mutations:(patch.mutations??[]).length})

async function setup(o={}){
 const dir=await mkdtemp(join(temp,'session-'))
 const {state}=await useMultiFileAuthState(dir)
 const map={known:o.known??true,fails:false}
 const ev=makeEventBuffer(silent)
 state.creds.me=ME;state.creds.myAppStateKeyId=keyId
 await state.keys.set({'app-state-sync-key':{[keyId]:key},'app-state-sync-version':{regular:o.legacy??newLTHashState()}})
 const save=state.keys.set.bind(state.keys);let saves=0
 state.keys.set=async data=>{
  if(Object.keys(data).join()!=='app-state-sync-version')throw Error('unexpected write')
  if(o.failAfter!==undefined&&saves++>=o.failAfter)throw Error('disk full')
  const regular=data['app-state-sync-version']?.regular
  if(o.strip&&regular){const {hash,indexValueMap,version}=regular;return save({'app-state-sync-version':{regular:{hash,indexValueMap,version}}})}
  return save(data)
 }
 const log=[],pages=[],events=[]
 ev.on('agent.update',u=>events.push({event:'agent.update',data:u}))
 ev.on('chat-assignment.update',u=>events.push({event:'chat-assignment.update',data:u}))
 globalThis.__chatAssignmentSocket={ev,authState:state,ws:Object.assign(new EventEmitter(),{isOpen:true}),registerSocketEndHandler:()=>{},registerConnectionEndHandler:()=>{},getMediaHost:()=>undefined,
  signalRepository:{lidMapping:{getLIDForPN:async(jid,opts)=>{if(opts?.useUSync!==false)throw Error('USync');return map.known&&jid===PN?LID:null},getPNForLID:async jid=>{if(map.fails)throw Error('store offline');return map.known&&jid===LID?PN_DEVICE:null}}},
  query:async iq=>{
   const c=getBinaryNodeChild(getBinaryNodeChild(iq,'sync'),'collection')
   if(c?.attrs.name!=='regular'&&c?.attrs.name!=='regular_low')throw Error('unexpected IQ')
   const sent=getBinaryNodeChild(c,'patch')
   if(sent){
    const patch=proto.SyncdPatch.decode(sent.content),decoded=[]
    await decodeSyncdMutations(patch.mutations,newLTHashState(),async()=>key,m=>decoded.push(m),true)
    log.push({kind:'patch',attrs:{...c.attrs},patch:summary(patch),decoded:decoded.map(m=>({index:m.index,operation:m.operation,version:m.syncAction.version,action:hex(proto.SyncActionValue.encode(m.syncAction.value).finish()),hasAgentId:Object.prototype.hasOwnProperty.call(m.syncAction.value?.chatAssignment??{},'deviceAgentId')}))})
    return {tag:'iq',attrs:{},content:[{tag:'sync',attrs:{},content:[{tag:'collection',attrs:{name:'regular',has_more_patches:'false'},content:[]}]}]}
   }
   const page=pages.shift()
   log.push({kind:'sync',attrs:{...c.attrs},response:page?{more:!!page.more,patches:(page.patches??[]).map(p=>hex(proto.SyncdPatch.encode(p).finish())),snapshot:page.snapshot?hex(page.snapshot):null}:null})
   return {tag:'iq',attrs:{},content:[{tag:'sync',attrs:{},content:[{tag:'collection',attrs:{name:c.attrs.name,has_more_patches:String(!!page?.more)},content:[
    ...(page?.snapshot?[{tag:'snapshot',attrs:{},content:page.snapshot}]:[]),
    ...(page?.patches??[]).map(p=>({tag:'patch',attrs:{},content:proto.SyncdPatch.encode(p).finish()}))]}]}]}
  }}
 const sock=makeChatsSocket({...DEFAULT_CONNECTION_CONFIG,auth:state,logger:silent,emitOwnEvents:o.emitOwn??true})
 const current=async()=>(await state.keys.get('app-state-sync-version',['regular'])).regular
 return {sock,state,ev,map,log,pages,events,current,dir}
}
const scenarios=[]
async function scenario(name,options,body){
 const h=await setup(options)
 const steps=[]
 // One step: run it, flush, and record what it did.
 const step=async(op,args,run)=>{
  const from=h.log.length,seen=h.events.length
  let result
  try{result={ok:(await run())??null}}catch(e){result=err(e)}
  h.ev.flush()
  const stored=await h.current()
  steps.push({op,...args,result,requests:h.log.slice(from),events:h.events.slice(seen),stored:{version:stored?.version??null,chatAssignments:directory(stored?.chatAssignments)}})
  return result
 }
 const api={
  ...h,
  push:(...pages)=>h.pages.push(...pages),
  sync:async(...actions)=>{h.pages.push(await encode(actions,await h.current()));return step('resync',{},()=>h.sock.resyncAppState(['regular'],false))},
  resync:(collection='regular')=>step('resync',collection==='regular'?{}:{collection},()=>h.sock.resyncAppState([collection],false)),
  getAgents:()=>step('getAgents',{},()=>h.sock.getAgents()),
  getChatAssignment:jid=>step('getChatAssignment',{jid},()=>h.sock.getChatAssignment(jid)),
  getAssignedChats:agent=>step('getAssignedChats',{agent},()=>h.sock.getAssignedChats(agent)),
  assignChat:(jid,agent)=>step('assignChat',{jid,agent},()=>h.sock.assignChat(jid,agent)),
  unassignChat:jid=>step('unassignChat',{jid},()=>h.sock.unassignChat(jid)),
  addLabel:(jid,label)=>step('addLabel',{jid,label},()=>h.sock.addLabel(jid,label)),
  known:value=>{if(h.map.known&&!value)throw Error('the Rust store cannot forget a mapping');h.map.known=value;steps.push({op:'mapping',known:value})},
  fails:value=>{h.map.fails=value;steps.push({op:'mappingFails',fails:value})},
 }
 snapshots={}
 await body(api)
 const level=options.strip||options.failAfter!==undefined||Object.keys(snapshots).length||steps.some(s=>s.op==='mappingFails')?'sync':'socket'
 scenarios.push({name,level,options:{legacy:stateJson(options.legacy),strip:!!options.strip,failAfter:options.failAfter??null,emitOwn:options.emitOwn??true,known:options.known??true},snapshots:Object.fromEntries(Object.entries(snapshots).map(([k,v])=>[k,v.plain])),steps})
 h.ev.destroy()
}

await scenario('keeps orphans across pages, resolves both addresses and buffers every transfer in order',{},async s=>{
 await s.sync(assign('desk'))
 await s.getChatAssignment(PN)
 await s.sync(agent('desk',2),agent('primary',0),assign('primary',PN),assign('desk'))
 await s.getAgents();await s.getChatAssignment(PN);await s.getChatAssignment(LID);await s.getAssignedChats('primary');await s.getAssignedChats('desk')
})
await scenario('ignores malformed SETs and assignment REMOVE, but processes agent deletion and REMOVE',{},async s=>{
 await s.sync(agent('desk'),assign('desk'),{...assign('ignored'),operation:REMOVE})
 await s.getChatAssignment(PN)
 await s.sync({...assign(),syncAction:{}},{...agent('desk'),syncAction:{}},assign('bad','invalid'))
 await s.getChatAssignment(PN)
 await s.sync(agent('desk',2,true));await s.getAgents()
 await s.sync({...agent('desk'),operation:REMOVE,syncAction:{}});await s.getAgents()
})
for(const id of ['',undefined])await scenario(`clears a known or pending assignment with ${JSON.stringify(id)}`,{},async s=>{
 await s.sync(agent('a'),assign('a'),assign(id,PN))
 await s.getChatAssignment(LID)
 await s.sync(assign('pending'),assign(id),agent('pending'))
 await s.getAssignedChats('pending')
})
for(const strip of [false,true]){
 const {state:legacy,patches}=await encode([agent('a',2),assign('a')])
 await scenario(`rebuilds an already synced store once (strip: ${strip})`,{legacy,strip},async s=>{
  s.push({patches:patches.slice(0,1),more:true},{patches:patches.slice(1)})
  await s.getAgents();await s.getChatAssignment(PN);await s.getAssignedChats('a')
  await s.resync();await s.getAssignedChats('a')
 })
}
await scenario('ignores mutations without a record',{},async s=>{
 const {patches}=await encode([agent('a',2)])
 s.push({patches:[{...patches[0],mutations:[{operation:SET},...patches[0].mutations]}]})
 await s.resync()
})
await scenario('leaves MAC checks of normal syncs to appStateMacVerification',{},async s=>{
 const {patches}=await encode([agent('a',2)])
 s.push({patches:[{...patches[0],patchMac:Buffer.alloc(32)}]})
 await s.resync()
})
await scenario('keeps the pages of a normal sync that fails later, and rebuilds on the next lookup',{},async s=>{
 const {patches}=await encode([agent('a',2),assign('a')])
 s.push({patches:patches.slice(0,1),more:true},{patches:[],more:true},{patches:[],more:true})
 await s.resync()
 s.push({patches})
 await s.getAssignedChats('a')
})
await scenario('uses the latest change once the two addresses of a chat are linked',{known:false},async s=>{
 s.push({patches:(await encode([agent('a',2),agent('b',3)])).patches});await s.resync()
 await s.assignChat(PN,'a');await s.assignChat(LID,'b')
 s.known(true)
 await s.getChatAssignment(PN);await s.getChatAssignment(LID);await s.getAssignedChats('a');await s.getAssignedChats('b')
})
await scenario('matches the device address the mapping store returns for a LID',{known:false},async s=>{
 s.push({patches:(await encode([agent('a',2),agent('b',3)])).patches});await s.resync()
 await s.assignChat(LID,'b');await s.assignChat(PN,'a')
 s.known(true)
 await s.getChatAssignment(LID);await s.getAssignedChats('b');await s.getAssignedChats('a')
})
await scenario('keeps an unassignment made before the two addresses of a chat are linked',{known:false},async s=>{
 s.push({patches:(await encode([agent('a',2)])).patches});await s.resync()
 await s.assignChat(PN,'a');await s.unassignChat(LID)
 s.known(true)
 await s.getChatAssignment(PN);await s.getAssignedChats('a')
})
{
 const {patches}=await encode([agent('a',2)])
 await scenario('reports saved changes when the snapshot replacing them cannot be saved',{failAfter:1},async s=>{
  const replacement=await snapshotPage(patches)
  s.push({patches,more:true},{patches:[],more:true},replacement,replacement,replacement)
  await s.resync()
 })
 await scenario('reports changes once when a snapshot replaces saved pages',{},async s=>{
  s.push({patches,more:true},{patches:[],more:true},await snapshotPage(patches))
  await s.resync();await s.getAgents()
 })
}
for(const fails of [false,true])await scenario(`reports what a replacement snapshot no longer has (failing lookup: ${fails})`,{},async s=>{
 await s.sync(agent('a',2),agent('b',3),assign('a'))
 const {patches}=await encode([{...agent('a',2),operation:REMOVE}],(await encode([agent('a',2),agent('b',3),assign('a')])).state)
 const kept=await encode([agent('b',3),agent('b',3),agent('b',3),agent('b',3)])
 s.push({patches,more:true},{patches:[],more:true},await snapshotPage(kept.patches))
 s.fails(fails)
 await s.resync()
 s.fails(false)
 await s.getAgents()
})
{
 const {patches,state:full}=await encode([agent('b',3),agent('a',2),assign('a')])
 const partial={agents:[{id:'a',name:'a',deviceId:2,deleted:false}],chats:{[LID]:'a'}}
 await scenario('does not report removals that later pages of a rebuild undo',{legacy:{...full,chatAssignments:{...partial,complete:false}}},async s=>{
  s.push({...(await snapshotPage(patches.slice(0,1))),more:true},{patches:patches.slice(1)})
  await s.getChatAssignment(LID)
 })
}
{
 const {state:legacy,patches}=await encode([agent('a',2)])
 await scenario('rebuilds before an assignment made immediately after upgrade',{legacy},async s=>{
  s.push({patches});await s.assignChat(PN,'a');await s.getChatAssignment(PN)
 })
 const latest=await encode([assign('a')],legacy)
 await scenario('only emits new changes when a rebuild page also includes historical records',{legacy},async s=>{
  s.push({patches:[...patches,...latest.patches]});await s.getAssignedChats('a')
 })
 await scenario('rejects an incomplete or unauthenticated bootstrap without replacing the stored version',{legacy},async s=>{
  const broken={...patches[0],patchMac:Buffer.alloc(32)}
  s.push({patches:[broken]},{patches:[broken]})
  await s.getAgents();await s.getChatAssignment(PN)
  s.push({patches});await s.getAgents()
 })
}
for(const emitOwn of [true,false])await scenario(`sends exact authenticated SETs, including the empty protobuf field (emitOwnEvents: ${emitOwn})`,{emitOwn},async s=>{
 await s.sync(agent('a',2))
 await s.getAgents()
 await s.assignChat(PN,'a');await s.getAssignedChats('a');await s.unassignChat(PN);await s.getChatAssignment(PN)
 await s.assignChat(LID,'')
})
// Beyond upstream's tests.
await scenario('refuses bad chats and blank agents before any request',{},async s=>{
 await s.getChatAssignment('nojid');await s.getAssignedChats(' ');await s.assignChat('bad jid@lid','a');await s.assignChat('bad jid@lid',' ');await s.unassignChat('@lid')
 await s.getAssignedChats('a')
 await s.getAssignedChats('missing')
})
await scenario('assigns groups and other chats under their own address',{},async s=>{
 await s.sync(agent('a',0),agent('b',2,true))
 await s.assignChat('120363000000000001@g.us','a');await s.assignChat('5511999000002:3@s.whatsapp.net','b');await s.assignChat('801:4@lid','a')
 await s.getAssignedChats('a');await s.getAssignedChats('b');await s.getChatAssignment('120363000000000001@g.us');await s.getAgents()
 await s.unassignChat('120363000000000001@g.us');await s.getAssignedChats('a')
})
await scenario('transfers a chat and drops an agent with its chats',{},async s=>{
 await s.sync(agent('a',2),agent('b',3),assign('a'),assign('b',PN),agent('c',4))
 await s.getChatAssignment(LID)
 await s.sync({...agent('b'),operation:REMOVE,syncAction:{}})
 await s.getChatAssignment(PN);await s.getAssignedChats('b');await s.getAgents()
 await s.sync(agent('b',5),assign('a',PN))
 await s.getAssignedChats('a');await s.getAssignedChats('b')
})
await scenario('other patches of regular keep the directory',{},async s=>{
 await s.sync(agent('a',2),assign('a'))
 await s.addLabel('',{id:'5',name:'Desk',color:3,deleted:false})
 await s.getAssignedChats('a')
 await s.sync(agent('b',3))
 await s.getAgents()
})
await scenario('a snapshot without any assignment reports the whole directory as gone',{},async s=>{
 await s.sync(agent('a',2),agent('b',0),assign('a'),assign('b',PN))
 const label={type:'regular',apiVersion:3,operation:SET,index:['label_edit','5'],syncAction:{labelEditAction:{name:'L',color:1}}}
 const {patches}=await encode([label],await s.current())
 const kept=await encode([label,label])
 s.push({patches,more:true},{patches:[],more:true},await snapshotPage(kept.patches))
 await s.resync()
 await s.getAgents()
})
await scenario('a rebuild that fails part way keeps the saved state and reports nothing',{legacy:(await encode([agent('a',2)])).state},async s=>{
 const {patches}=await encode([agent('a',2),agent('b',3)])
 const broken={...(await encode([assign('b')],(await encode([agent('a',2),agent('b',3)])).state)).patches[0],patchMac:Buffer.alloc(32)}
 s.push({patches,more:true},{patches:[broken]},{patches:[broken]})
 await s.getAgents()
 s.push({patches:(await encode([agent('a',2),agent('b',3),assign('b')])).patches})
 await s.getAssignedChats('b')
})
await scenario('an assignment syncs first and reports what it brought',{},async s=>{
 await s.sync(agent('a',2))
 s.push(await encode([agent('b',3),assign('a',PN)],await s.current()))
 await s.assignChat(LID,'b')
 await s.getChatAssignment(PN)
})
await scenario('other collections keep the assignment indexes as ordinary actions',{},async s=>{
 await s.sync(agent('a',2))
 const low=await encode([{...agent('x',4),type:'regular_low'},{...assign('a'),type:'regular_low'},{...agent('y',5),type:'regular_low',operation:REMOVE,syncAction:{}}])
 s.push({patches:low.patches})
 await s.resync('regular_low')
 await s.getAgents();await s.getAssignedChats('a')
})
{
 const {state:legacy}=await encode([agent('a',2)])
 const {patches}=await encode([agent('a',2),assign('a')])
 await scenario('a snapshot in a normal sync completes the directory',{legacy},async s=>{
  s.push(await snapshotPage(patches))
  await s.resync()
  await s.getAssignedChats('a')
 })
}
await scenario('normal syncs leave a store without a directory incomplete until a lookup',{legacy:(await encode([agent('a',2)])).state},async s=>{
 s.push({patches:(await encode([assign('a')],(await encode([agent('a',2)])).state)).patches})
 await s.resync()
 s.push({patches:(await encode([agent('a',2),assign('a')])).patches})
 await s.getAgents();await s.getAssignedChats('a')
})

await writeFile('tests/fixtures/chat_assignment.json',JSON.stringify({world:{me:ME,pn:PN,lid:LID,pnDevice:PN_DEVICE,keyId,keyData:hex(key.keyData),now:NOW},units,buffer,scenarios},null,1)+'\n')
await rm(temp,{recursive:true,force:true})
console.log(`units: ${Object.entries(units).map(([k,v])=>`${k} ${v.length}`).join(', ')}; buffer ${buffer.length}; scenarios ${scenarios.length} (${scenarios.filter(s=>s.level==='sync').length} below the socket)`)
