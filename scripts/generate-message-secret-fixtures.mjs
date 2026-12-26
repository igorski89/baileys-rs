// Original MIT 7.3.1 message-secret store (message-secret-store.ts, copied into
// the tree by scripts/oracle-tree.sh), with master's 6ea7170c (2026-12-22, ported
// early: a clearChat that keeps starred messages deletes no secrets) patched in over an in-memory key store with listIds
// and a fixed LID map, with 7.3.1's getMessageSecret/toMessageSecretBytes
// (message-addon-731.ts) and getRevokedMessageKey (process-message-731.ts).
//   node scripts/generate-message-secret-fixtures.mjs <oracle tree>
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys'),require=createRequire(resolve('.cache/fixture-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-message-secrets-'))
const cut=(text,from,to)=>{const a=text.indexOf(from),b=text.indexOf(to,a+from.length);if(a<0||b<0)throw Error(`slice ${from}..${to} not found`);return text.slice(a,b)}
const swap=(text,from,to)=>{if(!text.includes(from))throw Error(`import ${from} not found`);return text.replace(from,to)}
// The wall clock, for expiry: fixed per step.
let NOW=0
const RealDate=Date
globalThis.Date=class extends RealDate{constructor(...a){a.length?super(...a):super(NOW*1000)}static now(){return NOW*1000}}
try {
 let source=(await readFile(join(upstream,'WAProto/index.js'),'utf8')).replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href));await writeFile(join(temp,'proto.mjs'),source)
 for(const name of ['constants','jid-utils']) {let source=await readFile(join(upstream,`src/WABinary/${name}.ts`),'utf8');source=source.replace(/export enum WAJIDDomains \{([^}]+)\}/,(_,body)=>'export const WAJIDDomains = {'+body.replaceAll('=',':')+'}');await writeFile(join(temp,`${name}.mjs`),stripTypeScriptTypes(source).replaceAll("'./constants'","'./constants.mjs'"))}
 const g=await readFile(join(upstream,'src/Utils/generics.ts'),'utf8');await writeFile(join(temp,'generics.mjs'),stripTypeScriptTypes(cut(g,'export const toNumber','export type DebouncedTimeout')))
 const m=await readFile(join(upstream,'src/Utils/messages.ts'),'utf8');await writeFile(join(temp,'messages.mjs'),stripTypeScriptTypes(cut(m,'export const getContentType','/**\n * Extract the true message content')))
 const a=await readFile(join(upstream,'src/Utils/message-addon-731.ts'),'utf8');await writeFile(join(temp,'message-addon.mjs'),"import {normalizeMessageContent} from './messages.mjs';"+stripTypeScriptTypes(cut(a,'export type StoredMessageSecret','export interface MessageAddonParent')))
 let store=await readFile(join(upstream,'src/Utils/message-secret-store.ts'),'utf8')
 store=swap(store,"from 'lru-cache'",`from ${JSON.stringify(pathToFileURL(require.resolve('lru-cache')).href)}`)
 store=swap(store,"from 'protococktail'","from './proto.mjs'");store=swap(store,"from '../WABinary'","from './jid-utils.mjs'");store=swap(store,"from './generics'","from './generics.mjs'");store=swap(store,"from './message-addon'","from './message-addon.mjs'");store=swap(store,"from './messages'","from './messages.mjs'")
 // Strip mode has no parameter properties: the constructor assigns its four.
 const ctor=/constructor\(\s*private readonly keys: SignalKeyStore,\s*private readonly getMeId: \(\) => string \| undefined,\s*private readonly logger\?: ILogger,\s*\/\*\*[^*]*\*\/\s*private readonly lidMapping\?: Pick<LIDMappingStore, 'getLIDForPN' \| 'getPNForLID'>\s*\) \{\}/
 if(!ctor.test(store))throw Error('message-secret-store.ts: constructor not found')
 store=store.replace(ctor,'constructor(keys, getMeId, logger, lidMapping) { this.keys = keys; this.getMeId = getMeId; this.logger = logger; this.lidMapping = lidMapping }')
 // Upstream master 6ea7170c, its one hunk.
 const clearChat="\t\tif (action?.clearChatAction || type === 'clearChat' || action?.deleteChatAction || type === 'deleteChat') {\n"
 store=swap(store,clearChat,clearChat+"\t\t\t// the clear keeps starred messages (WAWebClearChatSync index). Which ones is not known here,\n\t\t\t// so every secret of the chat stays, or votes on a starred poll could no longer be read\n\t\t\tif (type === 'clearChat' && msgId === '0') return Promise.resolve()\n\n")
 await writeFile(join(temp,'store.mjs'),stripTypeScriptTypes(store))
 const p=await readFile(join(upstream,'src/Utils/process-message-731.ts'),'utf8')
 await writeFile(join(temp,'revoked.mjs'),"import {areJidsSameUser} from './jid-utils.mjs';export "+stripTypeScriptTypes(cut(p,'const getRevokedMessageKey','const REAL_MSG_STUB_TYPES')))
 const S=await import(pathToFileURL(join(temp,'store.mjs'))),{getRevokedMessageKey}=await import(pathToFileURL(join(temp,'revoked.mjs'))),{proto}=await import(pathToFileURL(join(temp,'proto.mjs')))
 const hex=b=>Buffer.from(b).toString('hex'),secret=n=>Buffer.alloc(32,n)
 const wire=m=>hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
 const lidMap={'200@s.whatsapp.net':'2000@lid','300@s.whatsapp.net':'3000@lid','100@s.whatsapp.net':'1000@lid','600@s.whatsapp.net':'6000:4@lid'},pnMap=Object.fromEntries(Object.entries(lidMap).map(([pn,lid])=>[lid,pn]))
 const lidMapping={getLIDForPN:async pn=>lidMap[pn]??null,getPNForLID:async lid=>pnMap[lid]??null}

 // Key ids (getMessageSecretKeyId).
 const keyIds=[]
 const remoteJids=['200@s.whatsapp.net','200:3@s.whatsapp.net','2000@lid','2000:5@lid','200@hosted','2000:2@hosted.lid','200@c.us','12_3@s.whatsapp.net','a_b@s.whatsapp.net','12:x@s.whatsapp.net','g%1@g.us','123-456@g.us','status@broadcast','x@newsletter','noat','','@g.us','a|b?c*/d\\e<f>g"h@g.us','tab\tjid@s.whatsapp.net','a@b@hosted.lid']
 for(const remoteJid of remoteJids)for(const participant of [undefined,'','300:2@s.whatsapp.net','3000@lid','300@hosted'])for(const fromMe of [false,true])for(const id of ['ID','A_B:C%D/E\\F<G>H"I|J?K*\u0001\u001f','','Ünï💚 -@','NUL\u0000'])for(const me of ['100:7@s.whatsapp.net',undefined]){
  const key={remoteJid,fromMe,id,...(participant===undefined?{}:{participant})};keyIds.push({key,me:me??null,id:S.getMessageSecretKeyId(key,me)??null})
 }
 keyIds.push({key:{fromMe:false,id:'X'},me:null,id:S.getMessageSecretKeyId({fromMe:false,id:'X'},undefined)??null})

 // Disappearing timers from context info (getEphemeralExpiration).
 const ephemeral=[]
 for(const message of [{conversation:'hi'},{extendedTextMessage:{text:'a',contextInfo:{expiration:604800}}},{ephemeralMessage:{message:{extendedTextMessage:{text:'a',contextInfo:{expiration:86400}}}}},{imageMessage:{contextInfo:{expiration:0}}},{messageContextInfo:{messageSecret:secret(1)},extendedTextMessage:{text:'a',contextInfo:{expiration:90}}},{viewOnceMessageV2:{message:{imageMessage:{contextInfo:{expiration:91}}}}},{reactionMessage:{text:'x'}},{protocolMessage:{type:0}},{pollCreationMessageV3:{name:'p',contextInfo:{expiration:92}}},{conversation:'x',extendedTextMessage:{contextInfo:{expiration:93}}},{},{documentWithCaptionMessage:{message:{documentMessage:{contextInfo:{expiration:94}}}}},{audioStickerMessage:{message:{stickerMessage:{contextInfo:{expiration:95}}}}}]){
  const bytes=proto.Message.encode(proto.Message.fromObject(message)).finish();ephemeral.push({message:hex(bytes),expiration:S.getEphemeralExpiration(proto.Message.decode(bytes))??null})
 }

 // Revoked message keys from our side (getRevokedMessageKey).
 const revoked=[]
 const revokes=[{remoteJid:'g@g.us',participant:'500@s.whatsapp.net',fromMe:false,id:'R'},{remoteJid:'g@g.us',participant:'5000:3@lid',fromMe:false,id:'R'},{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'R'},{remoteJid:'200@s.whatsapp.net',fromMe:true,id:'R'},{remoteJid:'g@g.us',fromMe:true,id:'R'}]
 const targets=[{id:'T'},{id:'T',participant:'300@s.whatsapp.net'},{id:'T',participant:'500:2@s.whatsapp.net'},{id:'T',participant:'5000@lid'},{id:'T',participant:'100@s.whatsapp.net'},{id:'T',participant:'1000:9@lid'},{id:'T',participant:''},{id:'T',participant:'200@s.whatsapp.net',fromMe:true,remoteJid:'other@g.us'}]
 for(const revokeKey of revokes)for(const targetKey of targets)for(const me of [{id:'100:7@s.whatsapp.net',lid:'1000:7@lid'},{id:'100:7@s.whatsapp.net'}])revoked.push({revokeKey,targetKey,me,key:getRevokedMessageKey(revokeKey,targetKey,{me})})

 // Store scenarios: each step, then every record in the key store.
 const wmi=(key,message,extra={})=>hex(proto.WebMessageInfo.encode(proto.WebMessageInfo.fromObject({key,message,...extra})).finish())
 const withSecret=(n,content={conversation:'x'})=>({...content,messageContextInfo:{messageSecret:typeof n==='number'?secret(n):n}})
 const scenarios=[]
 async function scenario(name,me,steps){
  NOW=1
  const data=new Map(),keys={get:async(type,ids)=>Object.fromEntries(ids.filter(id=>data.has(id)).map(id=>[id,data.get(id)])),set:async d=>{for(const [id,v] of Object.entries(d['message-secret']??{}))v?data.set(id,v):data.delete(id)},listIds:async function*(){yield* [...data.keys()]}}
  const store=new S.MessageSecretStore(keys,()=>me,undefined,lidMapping),out=[]
  for(const step of steps){
   NOW=step.now??1;let result
   if(step.op==='rememberMessages')store.rememberMessages(step.messages.map(m=>proto.WebMessageInfo.decode(Buffer.from(m,'hex'))))
   else if(step.op==='remember')store.remember(step.key,proto.Message.decode(Buffer.from(step.message,'hex')),step.timestampS)
   else if(step.op==='get'){const r=await store.get(step.key);result=r?{secret:hex(r.messageSecret),timestampS:r.timestampS??null}:null}
   else if(step.op==='forget')await store.forget(step.keys)
   else if(step.op==='forgetChat')await store.forgetChat(step.jid,step.untilS)
   else if(step.op==='applySyncAction')await store.applySyncAction({index:step.index,operation:step.operation,syncAction:step.action?{value:proto.SyncActionValue.decode(Buffer.from(step.action,'hex'))}:undefined})
   await store.flush()
   const records=Object.fromEntries([...data].sort(([a],[b])=>a<b?-1:a>b?1:0).map(([id,r])=>[id,{secret:hex(r.secret),timestampS:r.timestampS??null,expiresAtS:r.expiresAtS??null}]))
   out.push({...step,...(step.op==='get'?{result}:{}),records})
  }
  scenarios.push({name,me:me??null,steps:out})
 }
 const action=v=>hex(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(v)).finish()),SET=0,REMOVE=1
 const ME='100:7@s.whatsapp.net'
 await scenario('direct chat in both forms',ME,[
  {op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'A1'},withSecret(1),{messageTimestamp:1000}),wmi({remoteJid:'2000@lid',fromMe:false,id:'A2'},withSecret(2),{messageTimestamp:1100})]},
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:true,id:'O1'},message:wire(withSecret(3)),timestampS:1200},
  {op:'remember',key:{remoteJid:'2000@lid',fromMe:true,id:'O2'},message:wire(withSecret(4)),timestampS:1300},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'A1'},now:2000},
  {op:'get',key:{remoteJid:'2000@lid',fromMe:false,id:'A1'},now:2000},
  {op:'get',key:{remoteJid:'200:4@s.whatsapp.net',fromMe:true,id:'O1'},now:2000},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'none'},now:2000},
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',participant:'2000@lid',fromMe:false,id:'X1'},message:wire(withSecret(5)),timestampS:1400},
  {op:'forget',keys:[{remoteJid:'2000@lid',fromMe:false,id:'A1'},{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'X1'}]},
  {op:'forget',keys:[{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'A2'},{remoteJid:'2000:3@lid',fromMe:true,id:'O1'}]},
  {op:'forget',keys:[{remoteJid:'200@s.whatsapp.net',fromMe:true,id:'O2'}]},
  {op:'forget',keys:[{fromMe:false,id:'X'},{remoteJid:'200@s.whatsapp.net',fromMe:false}]},
 ])
 await scenario('groups with and without a participant',ME,[
  {op:'rememberMessages',messages:[wmi({remoteJid:'g1@g.us',participant:'300@s.whatsapp.net',fromMe:false,id:'G1'},withSecret(1),{messageTimestamp:1000}),wmi({remoteJid:'g1@g.us',participant:'3000:2@lid',fromMe:false,id:'G1'},withSecret(2),{messageTimestamp:1000}),wmi({remoteJid:'g1@g.us',participant:'400@s.whatsapp.net',fromMe:false,id:'G2'},withSecret(3),{messageTimestamp:1000}),wmi({remoteJid:'g1@g.us',participant:'400@s.whatsapp.net',fromMe:false,id:'G4'},withSecret(4)),wmi({remoteJid:'g2@g.us',participant:'400@s.whatsapp.net',fromMe:false,id:'G1'},withSecret(5))]},
  {op:'remember',key:{remoteJid:'g1@g.us',fromMe:true,id:'G3'},message:wire(withSecret(6)),timestampS:1500},
  {op:'remember',key:{remoteJid:'g1@g.us',participant:'400@s.whatsapp.net',fromMe:false,id:'G3'},message:wire(withSecret(8)),timestampS:1500},
  {op:'remember',key:{remoteJid:'g1@g.us',participant:'600@s.whatsapp.net',fromMe:false,id:'G5'},message:wire(withSecret(7))},
  {op:'forget',keys:[{remoteJid:'g1@g.us',fromMe:false,id:'G1'}]},
  {op:'forget',keys:[{remoteJid:'g1@g.us',participant:'400:3@s.whatsapp.net',fromMe:false,id:'G2'}]},
  {op:'forget',keys:[{remoteJid:'g1@g.us',fromMe:true,id:'G3'}]},
  {op:'forget',keys:[{remoteJid:'g1@g.us',participant:'6000@lid',fromMe:false,id:'G5'}]},
  {op:'forget',keys:[{remoteJid:'g1@g.us',participant:'',fromMe:false,id:'G4'}]},
 ])
 await scenario('statuses and disappearing messages',ME,[
  {op:'rememberMessages',messages:[wmi({remoteJid:'status@broadcast',participant:'200@s.whatsapp.net',fromMe:false,id:'S1'},withSecret(1),{messageTimestamp:1000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E1'},withSecret(2),{messageTimestamp:1000,ephemeralDuration:3600}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E2'},{ephemeralMessage:{message:withSecret(3,{extendedTextMessage:{text:'a',contextInfo:{expiration:600}}})}},{messageTimestamp:1000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E3'},withSecret(4,{extendedTextMessage:{text:'a',contextInfo:{expiration:600}}})),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E4'},withSecret(5,{extendedTextMessage:{text:'a',contextInfo:{expiration:700}}}),{messageTimestamp:1000,ephemeralDuration:50}),wmi({remoteJid:'status@broadcast',participant:'200@s.whatsapp.net',fromMe:false,id:'S2'},withSecret(6),{messageTimestamp:0})]},
  {op:'remember',key:{remoteJid:'status@broadcast',fromMe:true,id:'S3'},message:wire(withSecret(7,{extendedTextMessage:{text:'a',contextInfo:{expiration:5}}})),timestampS:2000},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E2'},now:1599},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E2'},now:1600},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E1'},now:4599},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E1'},now:4600},
  {op:'get',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'E3'},now:999999},
  {op:'get',key:{remoteJid:'status@broadcast',participant:'200@s.whatsapp.net',fromMe:false,id:'S1'},now:87400},
  {op:'get',key:{remoteJid:'status@broadcast',fromMe:true,id:'S3'},now:88399},
  {op:'get',key:{remoteJid:'status@broadcast',fromMe:true,id:'S3'},now:88400},
 ])
 await scenario('replays merge, and what is never kept',ME,[
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M1'},message:wire(withSecret(1))},
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M1'},message:wire(withSecret(1)),timestampS:1000},
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M1'},message:wire(withSecret(1))},
  {op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M2'},withSecret(2,{extendedTextMessage:{text:'a',contextInfo:{expiration:60}}}),{messageTimestamp:1000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M2'},withSecret(2))]},
  {op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M1'},withSecret(9))]},
  {op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M3'},withSecret(3),{messageTimestamp:1000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'M3'},withSecret(4),{messageTimestamp:1001})]},
  {op:'rememberMessages',messages:[wmi({remoteJid:'x@newsletter',fromMe:false,id:'N1'},withSecret(5)),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'B1'},withSecret(Buffer.alloc(31,6))),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'B2'},withSecret(Buffer.alloc(33,6))),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'B3'},{conversation:'no secret'}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:''},withSecret(6)),wmi({fromMe:false,id:'B4'},withSecret(6))]},
  {op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'W1'},{ephemeralMessage:{message:withSecret(7)}}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'W2'},{messageContextInfo:{messageSecret:Buffer.alloc(0)},ephemeralMessage:{message:withSecret(8)}}),wmi({remoteJid:'200@hosted',participant:'x',fromMe:false,id:'H0'},withSecret(10),{messageTimestamp:5}),wmi({remoteJid:'200:2@hosted',fromMe:false,id:'H1'},withSecret(11),{messageTimestamp:5})]},
  {op:'forget',keys:[{remoteJid:'2000@hosted.lid',fromMe:false,id:'H1'}]},
 ])
 await scenario('our own messages without an account id',undefined,[
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:true,id:'O1'},message:wire(withSecret(1)),timestampS:1000},
  {op:'remember',key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'O2'},message:wire(withSecret(2)),timestampS:1000},
  {op:'forget',keys:[{remoteJid:'200@s.whatsapp.net',fromMe:true,id:'O2'}]},
 ])
 const chatSet=()=>({op:'rememberMessages',messages:[wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'C1'},withSecret(1),{messageTimestamp:1000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'C2'},withSecret(2),{messageTimestamp:2000}),wmi({remoteJid:'200@s.whatsapp.net',fromMe:false,id:'C3'},withSecret(3)),wmi({remoteJid:'200@s.whatsapp.net',fromMe:true,id:'O1'},withSecret(4),{messageTimestamp:1500}),wmi({remoteJid:'2000@lid',fromMe:false,id:'L1'},withSecret(5),{messageTimestamp:1000}),wmi({remoteJid:'2000@lid',fromMe:false,id:'L2'},withSecret(6),{messageTimestamp:3000}),wmi({remoteJid:'g2@g.us',participant:'300@s.whatsapp.net',fromMe:false,id:'P1'},withSecret(7),{messageTimestamp:1000}),wmi({remoteJid:'g2@g.us',participant:'3000@lid',fromMe:false,id:'P2'},withSecret(8),{messageTimestamp:500}),wmi({remoteJid:'g2@g.us',participant:'400@s.whatsapp.net',fromMe:false,id:'P2'},withSecret(9),{messageTimestamp:500}),wmi({remoteJid:'g2@g.us',fromMe:true,id:'P3'},withSecret(10),{messageTimestamp:500})]})
 const dm=v=>action({deleteMessageForMeAction:{deleteMedia:false,messageTimestamp:v??1}})
 await scenario('deletes for me',ME,[chatSet(),
  {op:'applySyncAction',index:['deleteMessageForMe','200@s.whatsapp.net','C1','0','0'],operation:REMOVE,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe','200@s.whatsapp.net','C1','0','0'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe','g2@g.us','P1','0','300@s.whatsapp.net'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe','g2@g.us','P2','0','0'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe','2000@lid','O1','1','0'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['star','200@s.whatsapp.net','C2','0','0'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe','g2@g.us','P3','1'],operation:SET,action:null},
  {op:'applySyncAction',index:['deleteMessageForMe','2000@lid'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['deleteMessageForMe'],operation:SET,action:dm()},
  {op:'applySyncAction',index:['star','2000@lid','L1','0','0'],operation:SET,action:action({starAction:{starred:true}})},
 ])
 const range=r=>({messageRange:r})
 await scenario('chat clears and deletes',ME,[chatSet(),
  {op:'applySyncAction',index:['clearChat','200@s.whatsapp.net','1','0'],operation:REMOVE,action:action({clearChatAction:range({lastMessageTimestamp:5000})})},
  {op:'applySyncAction',index:['clearChat','200@s.whatsapp.net','1','0'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:1000})})},
  {op:'applySyncAction',index:['clearChat','2000@lid','1','0'],operation:SET,action:action({clearChatAction:range({lastSystemMessageTimestamp:2500})})},
  {op:'applySyncAction',index:['deleteChat','g2@g.us','1'],operation:SET,action:action({deleteChatAction:range({lastMessageTimestamp:500,lastSystemMessageTimestamp:9000})})},
  {op:'applySyncAction',index:['deleteChat','g2@g.us','1'],operation:SET,action:action({deleteChatAction:{}})},
  chatSet(),
  {op:'applySyncAction',index:['clearChat','200@s.whatsapp.net','1','0'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:0,lastSystemMessageTimestamp:1})})},
  chatSet(),
  {op:'applySyncAction',index:['clearChat','200@s.whatsapp.net','1','0'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:-5})})},
  {op:'applySyncAction',index:['x','2000@lid'],operation:SET,action:action({deleteChatAction:range({lastMessageTimestamp:2999})})},
  {op:'applySyncAction',index:['clearChat','g2@g.us'],operation:SET,action:null},
  {op:'applySyncAction',index:['clearChat'],operation:SET,action:null},
  chatSet(),
  {op:'applySyncAction',index:['clearChat','200@s.whatsapp.net','0','0'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:5000})})},
  {op:'applySyncAction',index:['clearChat','g2@g.us','0'],operation:SET,action:null},
  {op:'applySyncAction',index:['x','g2@g.us','0'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:600})})},
  {op:'applySyncAction',index:['deleteChat','2000@lid','0'],operation:SET,action:null},
  chatSet(),
  {op:'applySyncAction',index:['deleteChat','g2@g.us'],operation:SET,action:action({starAction:{starred:true}})},
  {op:'applySyncAction',index:['x','2000@lid','1'],operation:SET,action:action({clearChatAction:range({lastMessageTimestamp:1000})})},
  {op:'forgetChat',jid:'2000:1@lid',untilS:1500},
  {op:'forgetChat',jid:'g2@g.us',untilS:0},
 ])
 await writeFile('tests/fixtures/message_secrets.json',JSON.stringify({lidMap,keyIds,ephemeral,revoked,scenarios},null,1)+'\n')
 console.log(`Generated ${keyIds.length} key ids, ${ephemeral.length} timers, ${revoked.length} revoked keys and ${scenarios.length} store scenarios (${scenarios.reduce((n,s)=>n+s.steps.length,0)} steps)`)
}finally{globalThis.Date=RealDate;await rm(temp,{recursive:true,force:true})}
