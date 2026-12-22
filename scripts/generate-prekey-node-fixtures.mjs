// Upstream's pre-key upload, digest and signed pre-key rotation IQs, from its own code:
// xmppPreKey/xmppSignedPreKey and getNextPreKeysNode's node (Utils/signal.ts),
// digestKeyBundle and rotateSignedPreKey's queries (Socket/socket.ts).
// node scripts/generate-prekey-node-fixtures.mjs <upstream packages/baileys>
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile} from 'node:fs/promises'
import {join,resolve} from 'node:path'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys')
const read=f=>readFile(join(upstream,'src',f),'utf8')
const between=(text,start,end,from=0)=>{const i=text.indexOf(start,from);if(i<0)throw new Error(`not found: ${start}`);const j=text.indexOf(end,i+start.length);if(j<0)throw new Error(`not found: ${end}`);return text.slice(i,j)}
const signal=await read('Utils/signal.ts'),generics=await read('Utils/generics.ts'),socket=await read('Socket/socket.ts')
const helpers=between(generics,'export const encodeBigEndian','\nexport const toNumber')+between(signal,'export const xmppSignedPreKey','\nconst isValidUInt')
const upload=between(signal,'const node: BinaryNode = {','\n\t}\n',signal.indexOf('export const getNextPreKeysNode'))+'\n\t}'
const digest=between(socket,'query({','\n\t\t})',socket.indexOf('const digestKeyBundle')).slice('query('.length)
const rotate=between(socket,'await query({','\n\t\t})',socket.indexOf('const rotateSignedPreKey')).slice('await query('.length)
const source=stripTypeScriptTypes(`${helpers.replaceAll('export const','const')}
globalThis.__prekeys=(creds,preKeys,skey)=>{
const S_WHATSAPP_NET='@s.whatsapp.net',KEY_BUNDLE_TYPE=Buffer.from([5])
${upload}
return {upload:node,digest:${digest}},rotate:${rotate}}}
}`)
new Function("Buffer",source)(Buffer);const build=globalThis.__prekeys
const bytes=(n,seed)=>Buffer.from(Array.from({length:n},(_,i)=>(seed*31+i*7)&255))
const creds={registrationId:0x1234,signedIdentityKey:{public:bytes(32,1)},signedPreKey:{keyId:0x10203,keyPair:{public:bytes(32,2)},signature:bytes(64,3)}}
const preKeys={41:{public:bytes(32,4)},42:{public:bytes(32,5)},70000:{public:bytes(32,6)}}
const skey={keyId:0x10204,keyPair:{public:bytes(32,7)},signature:bytes(64,8)}
const json=n=>({tag:n.tag,attrs:n.attrs,content:n.content===undefined?null:Array.isArray(n.content)?n.content.map(json):Buffer.from(n.content).toString('hex')})
const out=build(creds,preKeys,skey)
const hex=b=>Buffer.from(b).toString('hex')
await writeFile('tests/fixtures/prekey_nodes.json',JSON.stringify({
  input:{registrationId:creds.registrationId,identity:hex(creds.signedIdentityKey.public),signed:{keyId:creds.signedPreKey.keyId,public:hex(creds.signedPreKey.keyPair.public),signature:hex(creds.signedPreKey.signature)},preKeys:Object.keys(preKeys).map(k=>({id:+k,public:hex(preKeys[k].public)})),rotate:{keyId:skey.keyId,public:hex(skey.keyPair.public),signature:hex(skey.signature)}},
  upload:json(out.upload),digest:json(out.digest),rotate:json(out.rotate)},null,1)+'\n')
console.log('Generated pre-key nodes')
