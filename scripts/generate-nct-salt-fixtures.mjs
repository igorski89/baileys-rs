// Upstream master #2438 at b3c2d0c5: run the real `ensureNctSalt`
// (`Socket/chats.ts`, sliced) on upstream's own `encodeSyncdPatch`,
// `extractSyncdPatches` and `applyAppStatePage`, and write
// tests/fixtures/nct_salt.json. Scenarios follow upstream's own
// "the salt of accounts that synced with an older version" tests
// (`__tests__/Socket/app-state-sync.test.ts`), plus a few more. Each records
// the IQs asked (version, return_snapshot), the page served for each, the
// plain snapshots by path, the saved state's version, the result and the
// `creds.update` emitted.
// Usage (tsx loader, node_modules linked as for the other 7.4 generators):
//   tsx scripts/generate-nct-salt-fixtures.mjs <upstream checkout at b3c2d0c5> [out]
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {createCipheriv} from 'node:crypto'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys'),out=process.argv[3]??'tests/fixtures/nct_salt.json'
const src=join(upstream,'packages/baileys/src'),url=p=>pathToFileURL(join(src,p)).href
const temp=await mkdtemp(join(tmpdir(),'baileys-nct-salt-'))
const hex=b=>Buffer.from(b).toString('hex')
try {
 const {proto}=await import(pathToFileURL(join(upstream,'packages/baileys/node_modules/protococktail/index.js')).href)
 const {encodeSyncdPatch,newLTHashState}=await import(url('Utils/chat-utils.ts'))
 const {getMediaKeys}=await import(url('Utils/messages-media.ts'))
 const {hmacSign}=await import(url('Utils/crypto.ts'))
 const chats=await readFile(join(src,'Socket/chats.ts'),'utf8')
 const i=chats.indexOf('\tconst ensureNctSalt = async'),j=chats.indexOf('\n\t/** fetch AB props */',i)
 if(i<0||j<0)throw new Error('ensureNctSalt not found')
 const factory=`import {Boom} from '@hapi/boom'
import {proto} from ${JSON.stringify(pathToFileURL(join(upstream,'packages/baileys/node_modules/protococktail/index.js')).href)}
import {extractSyncdPatches,newLTHashState} from ${JSON.stringify(url('Utils/chat-utils.ts'))}
import {applyAppStatePage} from ${JSON.stringify(url('Utils/app-state.ts'))}
export function make({authState,appStateQuery,ev,appStateMacVerification}){
 const name0='regular_high',appStateConnection=1,downloadOptions={},getMediaHost=()=>undefined
 const appStatePatchMutex={mutex:(_n,f)=>f()}
 const isAppStateConnectionActive=c=>c===appStateConnection
 const readAppState=async name=>{const {[name]:state}=await authState.keys.get('app-state-sync-version',[name]);return state??newLTHashState()}
${chats.slice(i,j)}
 return ensureNctSalt
}\n`
 await writeFile(join(temp,'ensure.ts'),factory)
 const {make}=await import(pathToFileURL(join(temp,'ensure.ts')).href)

 const name='regular_high',keyId=Buffer.from('fixture-key').toString('base64'),key={keyData:Buffer.alloc(32,7)}
 const salt=Buffer.alloc(32,5),other=Buffer.alloc(32,9)
 const {SET,REMOVE}=proto.SyncdMutation.SyncdOperation
 const encode=async(state,index,syncAction,operation=SET)=>{
  const next=await encodeSyncdPatch({type:name,apiVersion:1,operation,index,syncAction},keyId,state,async()=>key)
  return {state:next.state,patch:{...next.patch,version:{version:next.state.version}}}
 }
 // The snapshot's plain bytes by path, and the blob served for it.
 const blobs=new Map(),plains={}
 const snapshotOf=async(patches,path)=>{
  const {version,keyId:k,snapshotMac:mac}=patches.at(-1)
  const records=patches.flatMap(({mutations})=>mutations?.flatMap(m=>m.record?[m.record]:[])??[])
  const mediaKey=Buffer.alloc(32,11),{cipherKey,iv,macKey}=await getMediaKeys(mediaKey,'md-app-state')
  const plain=proto.SyncdSnapshot.encode({version,keyId:k,mac,records}).finish()
  const cipher=createCipheriv('aes-256-cbc',cipherKey,iv),enc=Buffer.concat([cipher.update(plain),cipher.final()])
  blobs.set(path,Buffer.concat([enc,hmacSign(Buffer.concat([iv,enc]),macKey).subarray(0,10)]));plains[path]=hex(plain)
  return proto.ExternalBlobReference.encode({mediaKey,directPath:path}).finish()
 }
 globalThis.fetch=async u=>{const path=new URL(u).pathname,body=blobs.get(path);if(!body)throw new Error(`no blob ${path}`);return new Response(new Uint8Array(body))}

 const mute=await encode(newLTHashState(),['mute','15555550101@s.whatsapp.net'],{muteAction:{muted:true,muteEndTimestamp:-1}})
 const set=await encode(mute.state,['nct_salt_sync'],{nctSaltSyncAction:{salt}})
 const remove=await encode(set.state,['nct_salt_sync'],{nctSaltSyncAction:{}},REMOVE)
 const again=await encode(set.state,['nct_salt_sync'],{nctSaltSyncAction:{salt:other}})
 const pin=await encode(set.state,['pin_v1','15555550101@s.whatsapp.net'],{pinAction:{pinned:true}})
 const emptySet=await encode(mute.state,['nct_salt_sync'],{nctSaltSyncAction:{salt:Buffer.alloc(0)}})
 const noValue=await encode(mute.state,['nct_salt_sync'],{nctSaltSyncAction:{}})
 const withSalt=await snapshotOf([mute.patch,set.patch],'/with-salt')
 const withoutSalt=await snapshotOf([mute.patch],'/without-salt')
 const withEmpty=await snapshotOf([mute.patch,emptySet.patch],'/with-empty')
 const withNoValue=await snapshotOf([mute.patch,noValue.patch],'/with-no-value')
 const patchHex=p=>hex(proto.SyncdPatch.encode(p).finish())
 const page=(snapshot,more,patches=[])=>({more,snapshot:snapshot?hex(snapshot):null,patches:patches.map(patchHex)})

 const scenarios=[]
 const run=async(label,{counter=1,present=null,saved=2,pages=[],keyMissing=false,verify={patch:false,snapshot:false}})=>{
  const creds={accountSyncCounter:counter,...(present===null?{}:{nctSalt:Buffer.from(present,'hex')})}
  const store={'app-state-sync-version':{[name]:{...set.state,version:saved}},'app-state-sync-key':{[keyId]:keyMissing?null:key}}
  const authState={creds,keys:{get:async(type,ids)=>Object.fromEntries(ids.map(id=>[id,store[type]?.[id]]).filter(([,v])=>v)),set:async()=>{throw new Error('nothing may be saved')}}}
  const requests=[],events=[],queue=[...pages]
  const appStateQuery=async node=>{
   requests.push({version:node.attrs.version,return_snapshot:node.attrs.return_snapshot})
   const next=queue.shift()
   if(!next)throw new Error('Connection Closed')
   if(next.fail)throw new Error(next.fail)
   return {tag:'iq',attrs:{},content:[{tag:'sync',attrs:{},content:[{tag:'collection',attrs:{name,has_more_patches:String(next.more)},content:[
    ...(next.snapshot?[{tag:'snapshot',attrs:{},content:Buffer.from(next.snapshot,'hex')}]:[]),
    ...next.patches.map(p=>({tag:'patch',attrs:{},content:Buffer.from(p,'hex')}))]}]}]}
  }
  const ev={emit:(n,d)=>events.push({name:n,nctSalt:d.nctSalt===undefined?null:hex(d.nctSalt)})}
  const ensure=make({authState,appStateQuery,ev,appStateMacVerification:verify})
  let result
  try{await ensure();result={ok:true}}catch(e){result={error:e?.message??String(e),status:e?.output?.statusCode??null,missingKey:e?.data?.isMissingKey===true,missingKeyIds:e?.data?.missingKeyIds??null}}
  scenarios.push({label,counter,present,saved,verify,keyMissing,pages,requests,result,events})
 }
 await run('salt in the snapshot',{pages:[page(withSalt,false)]})
 await run('salt in the snapshot, MAC checks on',{pages:[page(withSalt,false)],verify:{patch:true,snapshot:true}})
 await run('salt removed by a later patch',{saved:3,pages:[page(withSalt,true),page(null,false,[remove.patch])]})
 await run('salt replaced by a later patch',{saved:3,pages:[page(withSalt,true),page(null,false,[again.patch])]})
 await run('salt kept past a patch of something else',{saved:3,pages:[page(withSalt,true),page(null,false,[pin.patch])]})
 await run('no salt in the snapshot',{saved:1,pages:[page(withoutSalt,false)]})
 await run('an empty salt in the snapshot',{pages:[page(withEmpty,false)]})
 await run('a salt action without a value',{pages:[page(withNoValue,false)]})
 await run('the query fails',{pages:[{fail:'Connection Closed'}]})
 await run('a snapshot older than the saved state',{saved:3,pages:[page(withSalt,false)]})
 await run('a missing key',{pages:[page(withSalt,false)],keyMissing:true})
 await run('pagination that does not advance',{pages:[page(withSalt,true),page(null,true,[])]})
 await run('before the first sync',{counter:0,pages:[page(withSalt,false)]})
 await run('a salt already present',{present:hex(other),pages:[page(withSalt,false)]})
 await run('an empty salt already present',{present:'',pages:[page(withSalt,false)]})
 await run('nothing saved yet',{saved:0,pages:[page(withSalt,false)]})
 await writeFile(out,JSON.stringify({keyId,key:hex(key.keyData),snapshots:plains,scenarios},null,1)+'\n')
 console.log(`Generated ${scenarios.length} ensureNctSalt scenarios`)
}finally{await rm(temp,{recursive:true,force:true})}
