// Expected results for one page of an app-state collection, from upstream 7.2.2's applyAppStatePage with
// its real core. The core and the schema are npm packages, pinned to what v7.2.2 was built with:
//   npm install --prefix .cache/app-state-tools --ignore-scripts baileys-core@0.6.1 protococktail@3.1058448691.0
// Usage: node scripts/generate-app-state-page-fixtures.mjs <v7.2.2's packages/baileys>
// The collection is not `regular`: that one also collects chat assignments, which baileys-rs does not port yet.
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {createCipheriv} from 'node:crypto'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys'),require=createRequire(resolve('.cache/app-state-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-app-state-page-'))
const url=name=>pathToFileURL(require.resolve(name)).href,core=await import(url('baileys-core')),{proto}=await import(url('protococktail')),hex=b=>Buffer.from(b).toString('hex'),b64=b=>Buffer.from(b).toString('base64')
const NAME='regular_low'
try {
  const source=stripTypeScriptTypes(await readFile(join(upstream,'src/Utils/app-state.ts'),'utf8'))
  const body=source.slice(source.indexOf('const reconcileBatch'))
  await writeFile(join(temp,'page.mjs'),`import {processAppStatePatch,processAppStateSnapshot} from ${JSON.stringify(url('baileys-core'))};import {proto} from ${JSON.stringify(url('protococktail'))};class Boom extends Error{constructor(t,o){super(t);this.data=o?.data}};class LTHashMismatchError extends Error{constructor(n,v){super('LTHash verification failed for patch "'+n+'" at version '+v);this.name='LTHashMismatchError'}};const toNumber=v=>typeof v==='object'&&v?v.toNumber():(v??0),decodeSyncActionData=b=>proto.SyncActionData.decode(b);export const external={};const downloadExternalPatch=async ref=>{const found=external[ref.directPath];if(!found)throw Error('external patch unavailable');return found};`+body)
  const {applyAppStatePage,external}=await import(pathToFileURL(join(temp,'page.mjs')))
  const secrets={[b64([1,2,3])]:Buffer.alloc(32,7),[b64([4,5,6])]:Buffer.alloc(32,8)},ids=Object.keys(secrets).map(k=>Buffer.from(k,'base64')),lt=new core.LTHashAntiTampering(),tail=blob=>blob.length>=32?blob.subarray(blob.length-32):blob.subarray(Math.max(0,2*blob.length-32))
  const keysOf=id=>core.expandAppStateKeys(secrets[b64(id)]),fresh=()=>({version:0,hash:Buffer.alloc(128),indexValueMap:{}}),clone=s=>({version:s.version,hash:Buffer.from(s.hash),indexValueMap:{...s.indexValueMap}})
  let n=0
  // One record as a phone writes it; `edit` damages parts of it.
  const record=(index,stamp,{operation=0,key=0,edit={}}={})=>{const id=ids[key],k=keysOf(id),indexBytes=edit.indexBytes??Buffer.from(JSON.stringify(index)),action=edit.plain??proto.SyncActionData.encode({...(edit.noActionIndex?{}:{index:indexBytes}),value:proto.SyncActionValue.fromObject({timestamp:stamp,muteAction:{muted:true,muteEndTimestamp:stamp}}),version:2}).finish()
    const iv=Buffer.alloc(16,++n),c=createCipheriv('aes-256-cbc',k.valueEncryptionKey,iv);let enc=Buffer.concat([iv,c.update(action),c.final()]);if(edit.cipher)enc[enc.length-1]^=1
    const mac=Buffer.from(core.generateContentMac(operation+1,enc,id,k.valueMacKey));if(edit.valueMac)mac[0]^=1
    const indexMac=Buffer.from(core.generateIndexMac(indexBytes,k.indexKey));if(edit.indexMac)indexMac[0]^=1
    const blob=edit.blob??Buffer.concat([enc,mac])
    return {record:{...(edit.noIndex?{}:{index:edit.emptyIndex?{}:{blob:indexMac}}),...(edit.noValue?{}:{value:{blob}}),...(edit.noKey?{}:{keyId:{id}})},indexMac,valueMac:tail(blob),operation}}
  // What the sender's own state becomes. `map` is the sender's truth, so REMOVE subtracts what was there.
  const apply=(state,items)=>{const next=clone(state),sub=[],add=[],removed=new Set(items.filter(i=>i.operation===1).map(i=>b64(i.indexMac)))
    const seen={};for(const i of items){const k=b64(i.indexMac);if(i.operation===0){add.push(i.valueMac);if(!removed.has(k)){const prev=seen[k]??state.indexValueMap[k]?.valueMac;if(prev)sub.push(prev)}seen[k]=i.valueMac}else{const prev=state.indexValueMap[k]?.valueMac;if(prev)sub.push(prev)}}
    next.hash=Buffer.from(lt.subtractThenAdd(next.hash,sub,add));for(const i of items){const k=b64(i.indexMac);if(i.operation===1)delete next.indexValueMap[k];else next.indexValueMap[k]={valueMac:Buffer.from(i.valueMac)}}return next}
  const snapshot=(items,version,{key=0,edit={}}={})=>{const last=[...new Map(items.map(i=>[b64(i.indexMac),i])).values()],state={...apply(fresh(),last),version},k=keysOf(ids[key]),mac=Buffer.from(core.generateSnapshotMac(state.hash,BigInt(version),NAME,k.snapshotMacKey));if(edit.mac)mac[0]^=1
    return {state,message:{...(edit.noVersion?{}:{version:{version}}),records:items.map(i=>i.record),...(edit.noMac?{}:{mac}),...(edit.noKey?{}:{keyId:{id:ids[key]}})}}}
  const patch=(state,items,{version=state.version+1,key=0,edit={}}={})=>{const next={...apply(state,items),version},k=keysOf(ids[key]),snap=Buffer.from(core.generateSnapshotMac(next.hash,BigInt(version),NAME,k.snapshotMacKey));if(edit.snapshotMac)snap[0]^=1
    const mac=Buffer.from(core.generatePatchMac(snap,items.map(i=>i.valueMac),BigInt(version),NAME,k.patchMacKey));if(edit.patchMac)mac[0]^=1
    return {state:next,message:{...(edit.noVersion?{}:{version:{version}}),mutations:edit.external?[]:items.map(i=>({...(edit.noOperation?{}:{operation:edit.operation??i.operation}),...(i.bare?{}:{record:i.record})})),...(edit.external?{externalMutations:{directPath:edit.external}}:{}),...(edit.noSnapshotMac?{}:{snapshotMac:snap}),...(edit.noPatchMac?{}:{patchMac:mac}),...(edit.noKey?{}:{keyId:{id:ids[key]}})}}}
  const mute=i=>['mute',`${i}@s.whatsapp.net`],R=(i,stamp=i+1,o)=>record(mute(i),stamp,o)
  const base=snapshot([R(1),R(2),R(3)],5),pages=[]
  const page=(name,initial,{snapshot:s,patches=[]},options={})=>pages.push({name,initial,snapshot:s,patches,...options})
  page('snapshot',fresh(),{snapshot:base.message})
  page('empty snapshot',fresh(),{snapshot:snapshot([],4).message})
  page('empty page',base.state,{})
  page('snapshot replaces a state',base.state,{snapshot:snapshot([R(8)],9).message})
  page('snapshot and patch',fresh(),{snapshot:base.message,patches:[patch(base.state,[R(1,50)]).message]})
  page('snapshot with a repeated index',fresh(),{snapshot:snapshot([R(1,10),R(2,11),R(1,12)],6).message})
  page('snapshot with two keys',fresh(),{snapshot:snapshot([R(1),R(2,3,{key:1})],3).message})
  for(const edit of ['mac','noMac','noKey','noVersion'])page(`snapshot: ${edit}`,fresh(),{snapshot:snapshot([R(1),R(2)],3,{edit:{[edit]:true}}).message})
  const damaged={cipher:{cipher:true},valueMac:{valueMac:true},indexMac:{indexMac:true},'not an action':{plain:Buffer.from([0xff,0xff,0xff])},'empty action':{plain:Buffer.alloc(0)},'index not JSON':{indexBytes:Buffer.from('nope')},'index not strings':{indexBytes:Buffer.from('["mute",5]')},'index not a list':{indexBytes:Buffer.from('{"a":1}')},noActionIndex:{noActionIndex:true},noIndex:{noIndex:true},emptyIndex:{emptyIndex:true},noValue:{noValue:true},noKey:{noKey:true},'short value':{blob:Buffer.alloc(47,3)},'tiny value':{blob:Buffer.alloc(20,3)},'empty value':{blob:Buffer.alloc(0)}}
  for(const [label,edit] of Object.entries(damaged)){const bad=()=>R(2,77,{edit});page(`snapshot record: ${label}`,fresh(),{snapshot:snapshot([R(1),bad(),R(3)],6).message});page(`patch record: ${label}`,base.state,{patches:[patch(base.state,[R(1,60),bad(),R(4,61)]).message]});page(`patch record: ${label}, then another patch`,base.state,(()=>{const one=patch(base.state,[bad()]),two=patch(one.state,[R(5,62)]);return {patches:[one.message,two.message]}})())}
  page('set new and existing',base.state,{patches:[patch(base.state,[R(1,70),R(9,71)]).message]})
  page('remove',base.state,{patches:[patch(base.state,[R(2,72,{operation:1})]).message]})
  page('remove what is not there',base.state,{patches:[patch(base.state,[R(7,72,{operation:1})]).message]})
  page('set and remove one index',base.state,{patches:[patch(base.state,[R(2,73),R(2,74,{operation:1})]).message]})
  page('remove and set one index',base.state,{patches:[patch(base.state,[R(2,74,{operation:1}),R(2,73)]).message]})
  page('set one index twice',base.state,{patches:[patch(base.state,[R(2,75),R(2,76)]).message]})
  page('remove one index twice',base.state,{patches:[patch(base.state,[R(2,75,{operation:1}),R(2,76,{operation:1})]).message]})
  page('set twice beside a mutation without a record',base.state,{patches:[patch(base.state,[R(2,75),R(2,76),{bare:true,indexMac:Buffer.alloc(0),valueMac:Buffer.alloc(0),operation:2}]).message].map(m=>({...m,mutations:m.mutations.map(x=>x.operation===2?{operation:0}:x)}))})
  // A mutation without an index switches the hash to its older arithmetic.
  page('set and remove beside a mutation without a record',base.state,{patches:[patch(base.state,[R(2,75),R(2,76,{operation:1})]).message].map(m=>({...m,mutations:[...m.mutations,{operation:0}]}))})
  page('no mutations',base.state,{patches:[patch(base.state,[]).message]})
  page('operation left out',base.state,{patches:[patch(base.state,[R(1,78)],{edit:{noOperation:true}}).message]})
  page('unknown operation',base.state,{patches:[patch(base.state,[R(1,78)],{edit:{operation:5}}).message]})
  {const one=patch(base.state,[R(1,80)]),two=patch(one.state,[R(1,81),R(6,82)]),three=patch(two.state,[R(6,83,{operation:1})])
    page('three patches',base.state,{patches:[one,two,three].map(p=>p.message)});page('minimum inside the page',base.state,{patches:[one,two,three].map(p=>p.message)},{minimum:7});page('minimum above the page',base.state,{patches:[one,two,three].map(p=>p.message)},{minimum:20})
    page('minimum above a snapshot',fresh(),{snapshot:base.message},{minimum:5});page('minimum below a snapshot',fresh(),{snapshot:base.message},{minimum:4})
    page('a patch is missing',base.state,{patches:[one,three].map(p=>p.message)});page('starts too late',base.state,{patches:[two.message]});page('repeats the version',one.state,{patches:[one.message]})}
  page('first patch on an empty state',fresh(),{patches:[patch(fresh(),[R(1)],{version:1}).message]})
  page('late patch on an empty state',fresh(),{patches:[patch(fresh(),[R(1)],{version:9}).message]})
  for(const edit of ['snapshotMac','patchMac','noSnapshotMac','noPatchMac','noKey','noVersion'])page(`patch: ${edit}`,base.state,(()=>{const one=patch(base.state,[R(1,90)],{edit:{[edit]:true}}),two=patch(one.state,[R(4,91)]);return {patches:[one.message,two.message]}})())
  {const drifted=clone(base.state);drifted.hash[0]^=1;page('our hash drifted',drifted,{patches:[patch(base.state,[R(1,92)]).message]})}
  {const items=[R(1,93),R(8,94)];external['/external']={mutations:items.map(i=>({operation:0,record:i.record}))};page('external mutations',base.state,{patches:[patch(base.state,items,{edit:{external:'/external'}}).message]},{external:hex(proto.SyncdMutations.encode(external['/external']).finish())});page('external mutations missing',base.state,{patches:[patch(base.state,items,{edit:{external:'/gone'}}).message]})}
  for(const keys of ['missing','second missing','empty','error'])page(`keys: ${keys}`,fresh(),{snapshot:snapshot([R(1),R(2,3,{key:1})],3).message},{keys})
  page('keys: only the snapshot key missing',fresh(),{snapshot:snapshot([R(1)],3,{key:1}).message},{keys:'second missing'})
  page('keys: only the patch key missing',base.state,{patches:[patch(base.state,[R(1,95)],{key:1}).message]},{keys:'second missing'})
  const stateJson=s=>({version:Number(s.version),hash:hex(s.hash),macs:Object.fromEntries(Object.entries(s.indexValueMap).map(([k,v])=>[k,hex(v.valueMac)]).sort())}),cases=[]
  for(const p of pages)for(const validate of [false,true]){
    const wire={snapshot:p.snapshot?hex(proto.SyncdSnapshot.encode(p.snapshot).finish()):null,patches:p.patches.map(m=>hex(proto.SyncdPatch.encode(m).finish()))}
    const read={snapshot:p.snapshot?proto.SyncdSnapshot.decode(Buffer.from(wire.snapshot,'hex')):undefined,patches:wire.patches.map(w=>proto.SyncdPatch.decode(Buffer.from(w,'hex')))}
    const getKeys=async wanted=>{if(p.keys==='error')throw Error('key lookup failed');return Object.fromEntries(wanted.filter(id=>p.keys!=='missing'&&!(p.keys==='second missing'&&id===b64(ids[1]))).map(id=>[id,{keyData:p.keys==='empty'?Buffer.alloc(0):secrets[id]}]))}
    let expected=null,error=null
    try{const r=await applyAppStatePage(NAME,read,clone(p.initial),getKeys,{},undefined,{patch:validate,snapshot:validate},p.minimum??p.initial.version);expected={state:stateJson(r.state),mutations:Object.fromEntries(Object.entries(r.mutations).map(([k,v])=>[k,{index:v.index,value:v.syncAction.value?hex(proto.SyncActionValue.encode(v.syncAction.value).finish()):null}]))}}
    catch(e){error={name:e.name,message:e.message,missingKey:e.data?.isMissingKey===true}}
    cases.push({name:p.name,validate,initial:stateJson(p.initial),minimum:p.minimum??p.initial.version,keys:p.keys??'good',external:p.external??null,...wire,expected,error})
  }
  await writeFile('tests/fixtures/app_state_pages.json',JSON.stringify({collection:NAME,keys:Object.fromEntries(Object.entries(secrets).map(([k,v])=>[k,hex(v)])),cases},null,1)+'\n')
  console.log(`Generated ${cases.length} app-state pages`)
}finally{await rm(temp,{recursive:true,force:true})}
