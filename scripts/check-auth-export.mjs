// Used by the explicit Rust/Node interoperability test with synthetic snapshots.
//   node scripts/check-auth-export.mjs <export> [<upstream tree>] [<Baileys git with tag v7.3.1>]
// With the git, 7.3.1's useMultiFileAuthState (git show, not the tree) also
// reads the exported message-secret records and writes one for the import.
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
import {execFileSync} from 'node:child_process'
import assert from 'node:assert/strict'
const folder=resolve(process.argv[2])
const upstream=resolve(process.argv[3]??'../Baileys')
const require=createRequire(resolve('.cache/fixture-tools/package.json'))
const curve=require('libsignal/src/curve.js')
const temp=await mkdtemp(join(tmpdir(),'baileys-auth-interop-'))
try {
  const generics=await readFile(join(upstream,'src/Utils/generics.ts'),'utf8')
  await writeFile(join(temp,'generics.mjs'),stripTypeScriptTypes(generics.slice(generics.indexOf('export const BufferJSON'),generics.indexOf('export const getKeyAuthor'))))
  let source=await readFile(join(upstream,'WAProto/index.js'),'utf8')
  source=source.replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href))
  await writeFile(join(temp,'proto.mjs'),source)
  await writeFile(join(temp,'auth-utils.mjs'),'export function initAuthCreds(){ throw Error("Rust snapshot did not contain credentials") }')
  source=stripTypeScriptTypes(await readFile(join(upstream,'src/Utils/use-multi-file-auth-state.ts'),'utf8'))
    .replace("import { Mutex } from 'async-mutex'",`import mutex from ${JSON.stringify(pathToFileURL(require.resolve('async-mutex')).href)}; const {Mutex}=mutex`)
    .replace("'../../WAProto/index.js'","'./proto.mjs'").replace("'./auth-utils'","'./auth-utils.mjs'").replace("'./generics'","'./generics.mjs'")
  await writeFile(join(temp,'multi-file.mjs'),source)
  const {useMultiFileAuthState}=await import(pathToFileURL(join(temp,'multi-file.mjs')))
  const {state,saveCreds}=await useMultiFileAuthState(folder)
  assert.equal(state.creds.me.id,'test:7@s.whatsapp.net')
  assert.equal(state.creds.customFutureField,'preserved')
  assert.equal(state.creds.me.imgUrl,null)
  assert.equal(curve.verifySignature(Buffer.concat([Buffer.from([5]),state.creds.signedIdentityKey.public]),Buffer.concat([Buffer.from([5]),state.creds.signedPreKey.keyPair.public]),state.creds.signedPreKey.signature),true)
  const appKey=(await state.keys.get('app-state-sync-key',['synthetic'])).synthetic
  assert.equal(appKey.timestamp.toString(),'9223372036854775807')
  assert.deepEqual([...appKey.keyData],Array(32).fill(7))
  for(const type of ['pre-key','session','sender-key','sender-key-memory','app-state-sync-version','lid-mapping','device-list','tctoken','identity-key'])assert.ok((await state.keys.get(type,['synthetic'])).synthetic,type)
  state.creds.registered=false;state.creds.accountSyncCounter++
  await saveCreds()
  await state.keys.set({'identity-key':{synthetic:Buffer.alloc(33,31)},'device-list':{synthetic:null}})
  console.log('Upstream adapter resumed and updated the synthetic Rust export')
  const git=process.argv[4]
  if(git){
    const show=path=>execFileSync('git',['-C',resolve(git),'show',`v7.3.1:packages/baileys/src/${path}`],{encoding:'utf8',maxBuffer:1<<26})
    const generics731=show('Utils/generics.ts')
    await writeFile(join(temp,'generics-731.mjs'),stripTypeScriptTypes(generics731.slice(generics731.indexOf('export const BufferJSON'),generics731.indexOf('export const getKeyAuthor'))))
    const multiFile731=stripTypeScriptTypes(show('Utils/use-multi-file-auth-state.ts'))
    const rewritten=multiFile731
      .replace("import { Mutex } from 'async-mutex'",`import mutex from ${JSON.stringify(pathToFileURL(require.resolve('async-mutex')).href)}; const {Mutex}=mutex`)
      .replace("'protococktail'","'./proto.mjs'").replace("'./auth-utils'","'./auth-utils.mjs'").replace("'./generics'","'./generics-731.mjs'")
    for(const spec of ["'protococktail'","'./auth-utils'","'./generics'"])if(!multiFile731.includes(spec))throw Error(`7.3.1 adapter: import ${spec} not found`)
    await writeFile(join(temp,'multi-file-731.mjs'),rewritten)
    const {useMultiFileAuthState:use731}=await import(pathToFileURL(join(temp,'multi-file-731.mjs')))
    const {state:state731}=await use731(folder)
    // Records the Rust test put in, under upstream's ids (getMessageSecretKeyId).
    const ids=[]
    for await(const id of state731.keys.listIds('message-secret'))ids.push(id)
    assert.deepEqual(ids.sort(),['123-456@g.us_3000@lid_G%5f1','4915112345678@s.whatsapp.net_4915112345678@s.whatsapp.net_A1'])
    const {[ids[0]]:group}=await state731.keys.get('message-secret',[ids[0]])
    assert.ok(Buffer.isBuffer(group.secret));assert.deepEqual([...group.secret],Array(32).fill(5));assert.equal(group.timestampS,150);assert.equal(group.expiresAtS,undefined)
    const {[ids[1]]:direct}=await state731.keys.get('message-secret',[ids[1]])
    assert.deepEqual([...direct.secret],Array(32).fill(1));assert.equal(direct.timestampS,100);assert.equal(direct.expiresAtS,160)
    // One written by upstream, for the Rust import; and one it deletes.
    await state731.keys.set({'message-secret':{'1-2@g.us_5%3a1@lid_UP':{secret:Buffer.alloc(32,9),timestampS:77,expiresAtS:99},[ids[1]]:null}})
    console.log('Upstream 7.3.1 adapter read the exported message secrets and wrote one')
  }
}finally{await rm(temp,{recursive:true,force:true})}
