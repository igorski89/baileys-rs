// R28 (#3626): run upstream master's own picture-notification path (processNotification,
// appendNotification, handleNotification at b3c2d0c5) over the committed picture inputs of
// tests/fixtures/notifications.json, into tests/fixtures/notifications_picture.json. The full
// notification generator (generate-notification-fixtures.mjs) slices the 7.3 layout only.
// Usage: node scripts/generate-picture-notification-fixtures.mjs <upstream>/packages/baileys
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??"../Baileys/packages/baileys"),fixture=process.argv[3]??"tests/fixtures/notifications.json",out=process.argv[4]??"tests/fixtures/notifications_picture.json"
const require=createRequire(resolve('.cache/fixture-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-picture-'))
const clean=v=>Buffer.isBuffer(v)||v instanceof Uint8Array?{type:'Buffer',data:Buffer.from(v).toString('base64')}:Array.isArray(v)?v.map(clean):v&&typeof v==='object'?Object.fromEntries(Object.entries(v).filter(([,v])=>v!==undefined).map(([k,v])=>[k,clean(v)])):v
try{
 await writeFile(join(temp,'proto.mjs'),(await readFile(join(upstream,'../proto/index.js'),'utf8')).replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href)).replace('"long"',JSON.stringify(pathToFileURL(require.resolve('long')).href)))
 for(const name of ['constants','jid-utils','generic-utils']){
  let s=await readFile(join(upstream,`src/WABinary/${name}.ts`),'utf8');s=s.replace(/export enum (\w+) \{([^}]+)\}/g,(_,n,b)=>'export const '+n+' = {'+b.replaceAll('=',':')+'}')
  s=stripTypeScriptTypes(s).replaceAll("'./constants'","'./constants.mjs'").replaceAll("'./jid-utils'","'./jid-utils.mjs'").replace(/import \{\s*\} from '\.\/types'\s*/g,'').replace("import { Boom } from '@hapi/boom'","class Boom extends Error{constructor(message,options){super(message);this.output={statusCode:options?.statusCode??500}}}")
  s=s.replace("import { proto } from 'protococktail'","import { proto } from './proto.mjs'")
  await writeFile(join(temp,`${name}.mjs`),s)
 }
 const recv=await readFile(join(upstream,'src/Socket/messages-recv.ts'),'utf8'),decode=await readFile(join(upstream,'src/Utils/decode-wa-message.ts'),'utf8')
 const cut=(s,a,b)=>{const i=s.indexOf(a),j=s.indexOf(b,i);if(i<0||j<0)throw Error('upstream slice not found: '+a);return s.slice(i,j)}
 const addressing=cut(decode,'export const extractAddressingContext','\n}\n')+'\n}\n'
 const same=cut(recv,'const sameAddress =','\n')+'\n'
 const processing=cut(recv,'const processNotification =','\t/**\n\t * In-memory cache of storage JIDs')
 const append=cut(recv,'const appendNotification =','const processGroupNotification =')
 const handle=cut(recv,'const handleNotification =','\t/** from the end of a connection')
 const imports=`import {getAllBinaryNodeChildren,getBinaryNodeChild,getBinaryNodeChildren,getBinaryNodeChildString} from './generic-utils.mjs';import {areJidsSameUser,isJidGroup,isLidUser,isHostedLidUser,isPnUser,jidEncode,jidNormalizedUser} from './jid-utils.mjs';import {proto} from './proto.mjs';const WAMessageStubType=proto.WebMessageInfo.StubType;const isLidJid=j=>Boolean(isLidUser(j)||isHostedLidUser(j));`
 const factory=`export function make(){const events=[],upserts=[],acks=[];const shouldIgnoreJid=()=>false;const authState={creds:{me:{id:'100:7@s.whatsapp.net',lid:'900:7@lid'},accountSettings:{unarchiveChats:true}}};const ev={emit(name,data){events.push({name,data:JSON.parse(JSON.stringify(data))})}},notificationMutex={mutex:fn=>fn()},logger={debug(){},error(){},info(){},warn(){}};const learnUsernames=()=>{},getMessageKeyUsernames=()=>[];const processGroupNotification=async()=>{throw Error('w:gp2 not in this generator')};const upsertInboundMessage=async(m,kind)=>upserts.push({kind,wire:Buffer.from(proto.WebMessageInfo.encode(m).finish()).toString('hex')});const sendMessageAck=async node=>acks.push(node.attrs.id??null);`
 await writeFile(join(temp,'handler.mjs'),imports+stripTypeScriptTypes(addressing+factory+same+processing+append+handle+`return {handleNotification,events,upserts,acks}}`))
 const {make}=await import(pathToFileURL(join(temp,'handler.mjs')))
 const unwire=n=>({tag:n.tag,attrs:{...n.attrs},...(n.content===undefined?{}:{content:Array.isArray(n.content)?n.content.map(unwire):n.content&&n.content.type==='Buffer'?Buffer.from(n.content.data,'base64'):n.content})})
 const committed=JSON.parse(await readFile(fixture,'utf8')),rows=[]
 for(const [index,c] of committed.cases.entries()){
  if(c.node.attrs.type!=='picture')continue
  const h=make();let error;try{await h.handleNotification(unwire(c.node))}catch(e){error=e.message}
  rows.push({index,node:c.node,events:h.events.map(e=>({name:e.name,data:clean(e.data)})),upserts:h.upserts,acks:h.acks,error:error!==undefined})
 }
 await writeFile(out,JSON.stringify(rows,null,1)+'\n');console.log(`ran ${rows.length} picture cases`)
}finally{await rm(temp,{recursive:true,force:true})}
