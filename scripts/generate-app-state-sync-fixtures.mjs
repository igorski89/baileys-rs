// Scripted conversations with upstream 7.2.2's own app-state sync (syncAppStateCollection and resyncAppState,
// cut out of Socket/chats.ts), over its applyAppStatePage with the real core. Same tools as the page fixtures:
//   npm install --prefix .cache/app-state-tools --ignore-scripts baileys-core@0.6.1 protococktail@3.1058448691.0
// Usage: node scripts/generate-app-state-sync-fixtures.mjs <v7.2.2's packages/baileys>
// Chat assignments are not ported: for `regular` the harness gives applyAssignments nothing to do.
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {createCipheriv} from 'node:crypto'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys'),require=createRequire(resolve('.cache/app-state-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-app-state-sync-'))
const url=name=>pathToFileURL(require.resolve(name)).href,core=await import(url('baileys-core')),{proto}=await import(url('protococktail')),hex=b=>Buffer.from(b).toString('hex'),b64=b=>Buffer.from(b).toString('base64')
const slice=(text,from,to)=>{const i=text.indexOf(from),j=text.indexOf(to,i);if(i<0||j<0)throw Error(`cannot find ${from}`);return text.slice(i,j)}
try {
  const page=stripTypeScriptTypes(await readFile(join(upstream,'src/Utils/app-state.ts'),'utf8'))
  const chats=await readFile(join(upstream,'src/Socket/chats.ts'),'utf8'),utils=await readFile(join(upstream,'src/Utils/chat-utils.ts'),'utf8')
  // newLTHashState .. isAppStateSyncIrrecoverable: the blank state and the retry rules, as upstream has them.
  const rules=stripTypeScriptTypes(slice(utils,'export const newLTHashState','export const encodeSyncdPatch')).replaceAll('export const','const')
  // appStateQuery .. resyncAppState, the code under test, unchanged but for one probe on each collection's result.
  const probe='() => syncAppStateCollection(name, isInitialSync, connection))'
  let loop=slice(chats,'\tconst appStateQuery = async','\n\t/**\n\t * fetch the profile picture')
  if(!loop.includes(probe))throw Error('resyncAppState changed')
  loop=loop.replace(probe,'async () => { const r = await syncAppStateCollection(name, isInitialSync, connection); results.push([name, r ? r.version : null]); return r })')
  const harness=`import {processAppStatePatch,processAppStateSnapshot} from ${JSON.stringify(url('baileys-core'))};import {proto} from ${JSON.stringify(url('protococktail'))};
class Boom extends Error{constructor(t,o){super(t);this.data=o?.data;this.output={statusCode:o?.statusCode??500}}};class LTHashMismatchError extends Error{constructor(n,v){super('LTHash verification failed for patch "'+n+'" at version '+v);this.name='LTHashMismatchError'}};
const toNumber=v=>typeof v==='object'&&v?v.toNumber():(v??0),decodeSyncActionData=b=>proto.SyncActionData.decode(b),S_WHATSAPP_NET='s.whatsapp.net';
${rules}
const getBinaryNodeChild=(n,t)=>Array.isArray(n?.content)?n.content.find(c=>c.tag===t):undefined,assertNodeErrorFree=n=>{const e=getBinaryNodeChild(n,'error');if(e)throw new Boom(e.attrs.text||'Unknown error',{data:+e.attrs.code})};
const logger={info(){},warn(){},debug(){},trace(){},error(){}},config={options:{}},downloadOptions=config.options,getMediaHost=()=>undefined,ev={createBufferedFunction:f=>f};
const applyAssignments=async()=>({agents:{},chats:{},updates:[]}),missingAfterSnapshot=async()=>[],emitAssignmentUpdate=()=>{},signalRepository={lidMapping:{}};
const appStatePatchMutex={mutex:async(key,task)=>task()};
export const external={};const downloadExternalPatch=async ref=>{const found=external[ref.directPath];if(!found)throw Error('external patch unavailable');return found};
let authState,ws,appStateConnection=0,appStateMacVerification,blockedCollections,results,emitted,script,sent;
const query=async iq=>{const c=getBinaryNodeChild(getBinaryNodeChild(iq,'sync'),'collection');sent.push({name:c.attrs.name,version:c.attrs.version,returnSnapshot:c.attrs.return_snapshot});const step=script.shift();if(!step)throw Error('no scripted reply');if(step.close)ws.isOpen=false;if(step.throw)throw new Boom('query failed',{statusCode:500});
  return {tag:'iq',attrs:{},content:[{tag:'sync',attrs:{},content:Object.keys(step.collections??{}).map(name=>({tag:'collection',attrs:{name,...(step.type?{type:step.type}:{})},content:step.errorNode?[{tag:'error',attrs:step.errorNode}]:undefined}))}],collections:step.collections??{}}};
const extractSyncdPatches=async reply=>reply.collections;
const newAppStateChunkHandler=()=>({onMutation(m){emitted.push(m)}});
${stripTypeScriptTypes(page.slice(page.indexOf('const reconcileBatch')))}
${stripTypeScriptTypes(loop)}
export async function run(input){
  const store={...input.states};const writes=[];results=[];emitted=[];sent=[];script=[...input.replies];ws={isOpen:true};blockedCollections=new Set(input.blocked??[]);appStateMacVerification={snapshot:input.validate,patch:input.validate};
  authState={creds:{me:{id:'1@s.whatsapp.net'}},keys:{get:async(type,ids)=>{if(type==='app-state-sync-key')return Object.fromEntries(ids.filter(id=>input.keys[id]).map(id=>[id,{keyData:input.keys[id]}]));return Object.fromEntries(ids.filter(id=>store[id]).map(id=>[id,store[id]]))},
    set:async data=>{for(const [name,state] of Object.entries(data['app-state-sync-version'])){store[name]=state;writes.push([name,state.version])}}}};
  let error=null;try{await resyncAppState(input.names,false)}catch(e){error=e.message}
  return {sent,writes,store,results,emitted,blocked:[...blockedCollections],error,unused:script.length}}
`
  await writeFile(join(temp,'sync.mjs'),harness)
  const {run,external}=await import(pathToFileURL(join(temp,'sync.mjs')))

  // Records, snapshots and patches as a phone writes them (as in the page fixtures).
  const secrets={[b64([1,2,3])]:Buffer.alloc(32,7),[b64([4,5,6])]:Buffer.alloc(32,8)},ids=Object.keys(secrets).map(k=>Buffer.from(k,'base64')),lt=new core.LTHashAntiTampering(),tail=blob=>blob.length>=32?blob.subarray(blob.length-32):blob.subarray(Math.max(0,2*blob.length-32))
  const keysOf=id=>core.expandAppStateKeys(secrets[b64(id)]),fresh=()=>({version:0,hash:Buffer.alloc(128),indexValueMap:{}}),clone=s=>({version:s.version,hash:Buffer.from(s.hash),indexValueMap:{...s.indexValueMap}})
  let n=0
  const record=(index,stamp,{operation=0,key=0}={})=>{const id=ids[key],k=keysOf(id),indexBytes=Buffer.from(JSON.stringify(index)),action=proto.SyncActionData.encode({index:indexBytes,value:proto.SyncActionValue.fromObject({timestamp:stamp,muteAction:{muted:true,muteEndTimestamp:stamp}}),version:2}).finish()
    const iv=Buffer.alloc(16,++n),c=createCipheriv('aes-256-cbc',k.valueEncryptionKey,iv),enc=Buffer.concat([iv,c.update(action),c.final()]),mac=Buffer.from(core.generateContentMac(operation+1,enc,id,k.valueMacKey)),indexMac=Buffer.from(core.generateIndexMac(indexBytes,k.indexKey)),blob=Buffer.concat([enc,mac])
    return {record:{index:{blob:indexMac},value:{blob},keyId:{id}},indexMac,valueMac:tail(blob),operation}}
  const apply=(state,items)=>{const next=clone(state),sub=[],add=[],removed=new Set(items.filter(i=>i.operation===1).map(i=>b64(i.indexMac)))
    const seen={};for(const i of items){const k=b64(i.indexMac);if(i.operation===0){add.push(i.valueMac);if(!removed.has(k)){const prev=seen[k]??state.indexValueMap[k]?.valueMac;if(prev)sub.push(prev)}seen[k]=i.valueMac}else{const prev=state.indexValueMap[k]?.valueMac;if(prev)sub.push(prev)}}
    next.hash=Buffer.from(lt.subtractThenAdd(next.hash,sub,add));for(const i of items){const k=b64(i.indexMac);if(i.operation===1)delete next.indexValueMap[k];else next.indexValueMap[k]={valueMac:Buffer.from(i.valueMac)}}return next}
  const snapshot=(name,items,version,{key=0}={})=>{const last=[...new Map(items.map(i=>[b64(i.indexMac),i])).values()],state={...apply(fresh(),last),version},k=keysOf(ids[key])
    return {state,message:{version:{version},records:items.map(i=>i.record),mac:Buffer.from(core.generateSnapshotMac(state.hash,BigInt(version),name,k.snapshotMacKey)),keyId:{id:ids[key]}}}}
  const patch=(name,state,items,{version=state.version+1,key=0,external:path}={})=>{const next={...apply(state,items),version},k=keysOf(ids[key]),snap=Buffer.from(core.generateSnapshotMac(next.hash,BigInt(version),name,k.snapshotMacKey))
    const mac=Buffer.from(core.generatePatchMac(snap,items.map(i=>i.valueMac),BigInt(version),name,k.patchMacKey))
    return {state:next,message:{version:{version},mutations:path?[]:items.map(i=>({operation:i.operation,record:i.record})),...(path?{externalMutations:{directPath:path}}:{}),snapshotMac:snap,patchMac:mac,keyId:{id:ids[key]}}}}
  const mute=i=>['mute',`${i}@s.whatsapp.net`],R=(i,stamp=i+1,o)=>record(mute(i),stamp,o)
  const chain=(name,state,steps)=>{const out=[];for(const items of steps){const p=patch(name,state,items);out.push(p);state=p.state}return out}
  const reply=(collections)=>({collections}),one=(name,{snapshot:s,patches=[],more=false}={})=>reply({[name]:{snapshot:s,patches,hasMorePatches:more}})

  const L='regular_low',H='regular_high',G='regular'
  const base=snapshot(L,[R(1),R(2),R(3)],5),[p6,p7,p8]=chain(L,base.state,[[R(1,60)],[R(4,61),R(2,62,{operation:1})],[R(5,63)]])
  const later=snapshot(L,[R(1,60),R(3),R(4,61),R(5,63)],8)
  const highBase=snapshot(H,[R(7)],2),[h3]=chain(H,highBase.state,[[R(7,70)]])
  const regularBase=snapshot(G,[R(9)],3)
  const wrongKey=snapshot(L,[R(1),R(2)],4,{key:1})
  const scenarios=[]
  const add=(name,input)=>scenarios.push({name,...input})
  add('fresh collection: snapshot',{names:[L],replies:[one(L,{snapshot:base.message})]})
  add('fresh collection: snapshot then patches over pages',{names:[L],replies:[one(L,{snapshot:base.message,patches:[p6.message],more:true}),one(L,{patches:[p7.message],more:true}),one(L,{patches:[p8.message]})]})
  add('saved collection: patches',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message,p7.message]})]})
  add('saved collection: patches over pages',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message],more:true}),one(L,{patches:[p7.message,p8.message]})]})
  add('saved collection: nothing new',{names:[L],states:{[L]:base.state},replies:[one(L)]})
  add('saved collection: nothing new on a page with more',{names:[L],states:{[L]:base.state},replies:[one(L,{more:true}),one(L,{more:true})]})
  add('fresh collection: nothing at all',{names:[L],replies:[one(L)]})
  add('regular: fresh and empty is saved',{names:[G],replies:[one(G)]})
  add('regular: saved and nothing new is not saved',{names:[G],states:{[G]:regularBase.state},replies:[one(G)]})
  add('regular: snapshot',{names:[G],replies:[one(G,{snapshot:regularBase.message})]})
  add('missing collection in the reply, then recovered',{names:[L],states:{[L]:base.state},replies:[reply({}),one(L,{snapshot:later.message})]})
  add('missing collection twice: gives up',{names:[L],states:{[L]:base.state},replies:[reply({}),reply({})]})
  add('query fails twice: gives up, not blocked',{names:[L],states:{[L]:base.state},replies:[{throw:true},{throw:true}]})
  add('query fails once, then recovered',{names:[L],states:{[L]:base.state},replies:[{throw:true},one(L,{snapshot:later.message})]})
  add('collection answers type=error with an error child',{names:[L],states:{[L]:base.state},replies:[{type:'error',errorNode:{code:'500',text:'internal'},collections:{[L]:{patches:[],hasMorePatches:false}}},{type:'error',collections:{[L]:{patches:[],hasMorePatches:false}}}]})
  add('missing key twice: blocked',{names:[L],keys:'none',replies:[one(L,{snapshot:base.message}),one(L,{snapshot:base.message})]})
  add('missing key, then a snapshot with a known key',{names:[L],keys:'first',states:{[L]:base.state},replies:[one(L,{patches:[patch(L,base.state,[R(1,64,{key:1})],{key:1}).message]}),one(L,{snapshot:later.message})]})
  add('retry snapshot whose MAC key is missing: blocked when MACs are checked',{names:[L],keys:'first',replies:[{throw:true},one(L,{snapshot:wrongKey.message})]})
  add('a blocked collection that syncs is no longer blocked',{names:[L],blocked:[L,H],states:{[L]:base.state},replies:[one(L,{patches:[p6.message]})]})
  add('patch missed, then recovered by snapshot',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p7.message]}),one(L,{snapshot:later.message})]})
  add('patch repeated twice: gives up',{names:[L],states:{[L]:p6.state},replies:[one(L,{patches:[p6.message]}),one(L,{patches:[p6.message]})]})
  add('second page fails twice: first page kept',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message],more:true}),{throw:true},{throw:true}]})
  add('second page fails once, then recovered by snapshot',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message],more:true}),{throw:true},one(L,{snapshot:later.message})]})
  add('pagination does not advance',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[],more:true}),one(L,{snapshot:base.message,more:true})]})
  {const items=[R(1,65),R(8,66)];add('external mutations',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[patch(L,base.state,items,{external:'/external'}).message]})],external:{'/external':items}})}
  {const gone=patch(L,base.state,[R(1,65)],{external:'/gone'}).message;add('external mutations unavailable twice',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[gone]}),one(L,{patches:[gone]})]})}
  add('two collections, one IQ each',{names:[L,H],states:{[L]:base.state,[H]:highBase.state},replies:[one(L,{patches:[p6.message]}),one(H,{patches:[h3.message]})]})
  add('a collection the server adds is ignored',{names:[L],states:{[L]:base.state,[H]:highBase.state},replies:[reply({[L]:{patches:[p6.message],hasMorePatches:false},[H]:{patches:[h3.message],hasMorePatches:false}})]})
  add('a collection named twice is synced once',{names:[L,L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message]})]})
  add('first collection fails, the second still syncs',{names:[L,H],states:{[L]:base.state,[H]:highBase.state},replies:[{throw:true},{throw:true},one(H,{patches:[h3.message]})]})
  add('connection ends during a reply: nothing saved',{names:[L,H],states:{[L]:base.state,[H]:highBase.state},replies:[{...one(L,{patches:[p6.message]}),close:true}]})
  add('connection ends during the second page',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message],more:true}),{...one(L,{patches:[p7.message]}),close:true}]})
  {const snap6=snapshot(L,[R(1,60),R(2),R(3)],6);add('fails, recovers with more, fails again, recovers',{names:[L],states:{[L]:base.state},replies:[{throw:true},one(L,{snapshot:snap6.message,more:true}),{throw:true},one(L,{snapshot:later.message})]})
    add('retry snapshot at the version of a saved page',{names:[L],states:{[L]:base.state},replies:[one(L,{patches:[p6.message],more:true}),{throw:true},one(L,{snapshot:snap6.message})]})}
  {const other=snapshot(L,[R(1,5,{key:1})],4,{key:1});add('second failure arrives as the connection ends: not counted',{names:[L],keys:'first',states:{[L]:base.state},replies:[one(L,{patches:[patch(L,base.state,[R(1,64,{key:1})],{key:1}).message]}),{...one(L,{snapshot:other.message}),close:true}]})}
  add('connection ends on a failing query: not counted, not blocked',{names:[L],keys:'none',states:{[L]:base.state},replies:[{throw:true,close:true}]})

  const stateJson=s=>({version:Number(s.version),hash:hex(s.hash),macs:Object.fromEntries(Object.entries(s.indexValueMap).map(([k,v])=>[k,hex(v.valueMac)]).sort())})
  const wireCollection=c=>({snapshot:c.snapshot?hex(proto.SyncdSnapshot.encode(c.snapshot).finish()):null,patches:(c.patches??[]).map(m=>hex(proto.SyncdPatch.encode(m).finish())),more:!!c.hasMorePatches})
  const cases=[]
  for(const s of scenarios)for(const validate of [false,true]){
    for(const k of Object.keys(external))delete external[k]
    for(const [path,items] of Object.entries(s.external??{}))external[path]={mutations:items.map(i=>({operation:i.operation,record:i.record}))}
    const keys=s.keys==='none'?{}:s.keys==='first'?{[b64(ids[0])]:secrets[b64(ids[0])]}:secrets
    const replies=s.replies.map(r=>({...r,collections:r.collections?Object.fromEntries(Object.entries(r.collections).map(([n,c])=>{const w=wireCollection(c);return [n,{snapshot:w.snapshot?proto.SyncdSnapshot.decode(Buffer.from(w.snapshot,'hex')):undefined,patches:w.patches.map(p=>proto.SyncdPatch.decode(Buffer.from(p,'hex'))),hasMorePatches:w.more}]})):undefined}))
    const states=Object.fromEntries(Object.entries(s.states??{}).map(([n,st])=>[n,clone(st)]))
    const r=await run({names:s.names,replies,states,keys,validate,blocked:s.blocked})
    if(r.error)throw Error(`${s.name}: resyncAppState threw ${r.error}`)
    cases.push({name:s.name,validate,names:s.names,keys:Object.keys(keys),blocked:s.blocked??[],states:Object.fromEntries(Object.entries(s.states??{}).map(([n,st])=>[n,stateJson(st)])),
      external:Object.fromEntries(Object.entries(external).map(([p,m])=>[p,hex(proto.SyncdMutations.encode(m).finish())])),
      replies:s.replies.map(x=>({throw:!!x.throw,close:!!x.close,type:x.type??null,error:x.errorNode??null,collections:x.collections?Object.fromEntries(Object.entries(x.collections).map(([n,c])=>[n,wireCollection(c)])):{}})),
      expected:{sent:r.sent,writes:r.writes.map(([n,v])=>[n,Number(v)]),store:Object.fromEntries(Object.entries(r.store).map(([n,st])=>[n,stateJson(st)])),results:r.results.map(([n,v])=>[n,v===null?null:Number(v)]),
        mutations:r.emitted.map(m=>({index:m.index,value:m.syncAction.value?hex(proto.SyncActionValue.encode(m.syncAction.value).finish()):null})),blocked:r.blocked,unused:r.unused}})
  }
  await writeFile('tests/fixtures/app_state_sync.json',JSON.stringify({keys:Object.fromEntries(Object.entries(secrets).map(([k,v])=>[k,hex(v)])),cases},null,1)+'\n')
  console.log(`Generated ${cases.length} app-state sync conversations`)
}finally{await rm(temp,{recursive:true,force:true})}
