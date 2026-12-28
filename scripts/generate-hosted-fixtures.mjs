// Hosted (business-API) devices: device 99, `@hosted` and `@hosted.lid`
// (roadmap track 1), from a built, runnable upstream 7.3.1 checkout
// (`pnpm install && pnpm build`, so packages/baileys/lib exists):
//   devices:   USync device replies, encoded and parsed by USyncQuery (device
//              and LID protocols), then extractDeviceJids for several own JIDs;
//   addresses: the repository's jidToSignalProtocolAddress, errors included;
//   mapping:   LIDMappingStore with hosted pairs: stored rows and lookups
//              (local only, no USync);
//   decode:    decryptMessageNode over 1:1, group, status and own stanzas from
//              and to hosted JIDs, with a real repository whose decrypt is
//              replaced by a recorder (no crypto): the key, cleanMessage's
//              key, the address each part is decrypted on, and the mapping and
//              session rows afterwards (the envelope's LID mapping and its
//              session migration);
//   flows:     a receiver repository decrypting ciphertexts that upstream
//              repositories of hosted and other devices sent, and encrypting
//              back (each reply decrypted by its peer), around mappings and
//              migrations. The receiver's keys are recorded so a Rust store can
//              be set up with them; all keys are synthetic and made per run.
//   node scripts/generate-hosted-fixtures.mjs <upstream 7.3.1 checkout>
import {readFile,writeFile} from 'node:fs/promises'
import {resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const root=resolve(process.argv[2]??'../Baileys')
const lib=p=>import(pathToFileURL(resolve(root,'packages/baileys/lib',p)).href)
const {makeLibSignalRepository}=await lib('Signal/libsignal.js')
const {addTransactionCapability,initAuthCreds}=await lib('Utils/auth-utils.js')
const {generateSignalPubKey}=await lib('Utils/crypto.js')
const {extractDeviceJids}=await lib('Utils/signal.js')
const {USyncQuery}=await lib('WAUSync/index.js')
const {encodeBinaryNode}=await lib('WABinary/encode.js')
const {decodeBinaryNode}=await lib('WABinary/decode.js')
const {decryptMessageNode}=await lib('Utils/decode-wa-message.js')
const {cleanMessage}=await lib('Utils/process-message.js')
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const hex=b=>Buffer.from(b).toString('hex')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const node=(tag,attrs,content)=>({tag,attrs,...(content!==undefined?{content}:{})})
const base=JSON.parse(await readFile('tests/fixtures/direct.json','utf8')).initial.alice
const R=n=>{const v=structuredClone(base);Object.values(v._sessions)[0].registrationId=n;return v}

function authState(creds=initAuthCreds()){
 const rows=new Map(),reads=[]
 const keys={
  get:async(type,ids)=>{const out={};for(const id of ids){reads.push(`${type}/${id}`);const v=rows.get(`${type}/${id}`);if(v!==null&&v!==undefined)out[id]=v}return out},
  set:async data=>{for(const [type,entries] of Object.entries(data))for(const [id,v] of Object.entries(entries)){if(v===null||v===undefined)rows.delete(`${type}/${id}`);else rows.set(`${type}/${id}`,v)}},
  async *listIds(type){for(const k of [...rows.keys()].sort())if(k.startsWith(`${type}/`))yield k.slice(type.length+1)},
 }
 return {auth:{creds,keys:addTransactionCapability(keys,silent,{maxCommitRetries:1,delayBetweenTriesMs:0})},rows,reads}
}
const rowsOf=(rows,type)=>Object.fromEntries([...rows].filter(([k])=>k.startsWith(`${type}/`)).map(([k,v])=>[k.slice(type.length+1),v]).sort(([a],[b])=>a<b?-1:1))

// ---- devices
const ME='100000000001:7@s.whatsapp.net',ME_LID='900000000001:7@lid'
const dev=(id,ki,hosted)=>node('device',{id:String(id),...(ki!==undefined?{'key-index':String(ki)}:{}),...(hosted!==undefined?{is_hosted:hosted}:{})})
const user=(jid,devices,lid)=>node('user',{jid},[...(lid?[node('lid',{val:lid})]:[]),node('devices',{},[node('device-list',{},devices),node('key-index-list',{ts:'1700000000'},Buffer.from([1]))])])
const replies=[
 [user('5511900000001@s.whatsapp.net',[dev(0),dev(2,1),dev(99,2)],'18000000000001@lid')],
 [user('5511900000002@s.whatsapp.net',[dev(0),dev(99,3,'true'),dev(5,4)])],
 [user('18000000000003@lid',[dev(0),dev(99,5),dev(1,6,'true'),dev(4,7)])],
 [user('18000000000004@hosted.lid',[dev(0),dev(99,8,'true'),dev(3,9)])],
 [user('5511900000005@hosted',[dev(0),dev(99,1),dev(6,2,'true'),dev(7,3,'false')])],
 [user('5511900000006@s.whatsapp.net',[dev(99),dev(99,0),dev(98,4,'true')])],
 [user('100000000001@s.whatsapp.net',[dev(0),dev(7,1),dev(99,2)]),user('900000000001@lid',[dev(0),dev(7,1),dev(99,2,'true')])],
 [user('5511900000007@s.whatsapp.net',[dev(0),dev(99,1,'TRUE'),dev(3,2,'1')]),user('18000000000007@lid',[dev(99,3),dev(0)])],
]
const owners=[[ME,ME_LID],['100000000001:99@hosted','900000000001:99@hosted.lid'],['100000000001@s.whatsapp.net','900000000001']]
const query=()=>new USyncQuery().withDeviceProtocol().withLIDProtocol()
const devices=[]
for(const users of replies){
 const reply=node('iq',{type:'result'},[node('usync',{},[node('list',{},users)])])
 const wire=encodeBinaryNode(reply)
 const parsed=query().parseUSyncQueryResult(await decodeBinaryNode(wire))
 const extracted=[]
 for(const [me,meLid] of owners)for(const exclude of [false,true])extracted.push({me,meLid,exclude,result:extractDeviceJids(parsed.list,me,meLid,exclude).map(({user,device,domainType,server})=>({user,device,domainType,server}))})
 devices.push({reply:hex(wire),extracted})
}

// ---- addresses
const probe=makeLibSignalRepository(authState().auth,silent)
const addressJids=['5511900000001:99@hosted','5511900000001@hosted','5511900000001:3@hosted','18000000000001:99@hosted.lid','18000000000001@hosted.lid','18000000000001:2@hosted.lid','5511900000001:99@s.whatsapp.net','18000000000001:99@lid','5511900000001:4@s.whatsapp.net','18000000000001:4@lid','5511900000001:0@hosted','5511900000001_128:99@hosted','@hosted']
const addresses=addressJids.map(jid=>{try{return {jid,address:probe.jidToSignalProtocolAddress(jid)}}catch(e){return {jid,error:e.message}}})

// ---- mapping
const mapping=[]
{
 const {auth,rows}=authState(),repo=makeLibSignalRepository(auth,silent),lm=repo.lidMapping,steps=[]
 const store=async pairs=>{let error=null;try{await lm.storeLIDPNMappings(pairs)}catch(e){error=e.message}steps.push({op:'store',pairs,error,rows:rowsOf(rows,'lid-mapping')})}
 const lookups=async()=>{
  const pns=['5511900000001:99@hosted','5511900000001@hosted','5511900000001@s.whatsapp.net','5511900000001:3@s.whatsapp.net','5511900000002:99@hosted','5511900000002:99@s.whatsapp.net','5511900000002@hosted','5511900000009:99@hosted','18000000000001@hosted.lid']
  const lids=['18000000000001:99@hosted.lid','18000000000001@hosted.lid','18000000000001:3@lid','18000000000002:99@hosted.lid','18000000000002:99@lid','18000000000002@lid','18000000000009:99@hosted.lid','5511900000001@hosted']
  steps.push({op:'lookup',lid:await Promise.all(pns.map(async pn=>[pn,await lm.getLIDForPN(pn,{useUSync:false})])),pn:await Promise.all(lids.map(async lid=>[lid,await lm.getPNForLID(lid)])),lids:await lm.getLIDsForPNs(pns,{useUSync:false}),pns:await lm.getPNsForLIDs(lids)})
 }
 await store([{pn:'5511900000001@hosted',lid:'18000000000001@hosted.lid'}])
 await store([{pn:'5511900000002:99@hosted',lid:'18000000000002:99@lid'}])
 await store([{pn:'18000000000003@hosted.lid',lid:'5511900000003@hosted'}])
 await store([{pn:'5511900000004@hosted',lid:'5511900000004@s.whatsapp.net'}])
 await lookups()
 mapping.push({name:'hosted-pairs',steps})
}

// ---- decode
const M=m=>proto.Message.encode(proto.Message.fromObject(m)).finish()
const padded=m=>Buffer.concat([Buffer.from(M(m)),Buffer.from([1])])
const text={conversation:'hosted hello'}
const skdm={senderKeyDistributionMessage:{groupId:'120363000000000001@g.us',axolotlSenderKeyDistributionMessage:Buffer.from('00','hex')}}
const enc=(type,tag)=>node('enc',{v:'2',type},Buffer.from(tag))
const G='120363000000000001@g.us'
const decodeCases=[
 {id:'H1',stanza:node('message',{from:'5511900000001:99@hosted',id:'H1',t:'1800000000',sender_lid:'18000000000001:99@hosted.lid',addressing_mode:'pn'},[enc('msg','a')])},
 {id:'H2',stanza:node('message',{from:'18000000000001:99@hosted.lid',id:'H2',t:'1800000000',sender_pn:'5511900000001:99@hosted',addressing_mode:'lid'},[enc('msg','b')])},
 {id:'H3',stanza:node('message',{from:'5511900000003:2@s.whatsapp.net',id:'H3',t:'1800000000',sender_lid:'18000000000003:2@lid'},[enc('pkmsg','c')])},
 {id:'H4',stanza:node('message',{from:'5511900000002:3@s.whatsapp.net',id:'H4',t:'1800000000'},[enc('msg','d')])},
 {id:'H5',stanza:node('message',{from:'5511900000002:99@hosted',id:'H5',t:'1800000000'},[enc('msg','e')])},
 {id:'H6',stanza:node('message',{from:G,participant:'5511900000001:99@hosted',participant_lid:'18000000000001:99@hosted.lid',id:'H6',t:'1800000000',addressing_mode:'pn'},[enc('pkmsg','f')])},
 {id:'H7',stanza:node('message',{from:G,participant:'18000000000002:99@hosted.lid',participant_pn:'5511900000002:99@hosted',id:'H7',t:'1800000000',addressing_mode:'lid'},[enc('pkmsg','g')])},
 {id:'H8',stanza:node('message',{from:ME,recipient:'5511900000001@hosted',id:'H8',t:'1800000000'},[enc('msg','h')])},
 {id:'H9',stanza:node('message',{from:ME_LID,recipient:'18000000000001@hosted.lid',id:'H9',t:'1800000000'},[enc('msg','i')])},
 {id:'H10',stanza:node('message',{from:'status@broadcast',participant:'5511900000001:99@hosted',id:'H10',t:'1800000000'},[enc('pkmsg','j')])},
 {id:'H11',stanza:node('message',{from:'18000000000005:99@hosted.lid',id:'H11',t:'1800000000'},[enc('pkmsg','k')])},
 {id:'H12',stanza:node('message',{from:'5511900000003:2@s.whatsapp.net',id:'H12',t:'1800000000',sender_lid:'18000000000003:2@hosted.lid'},[enc('pkmsg','l')])},
 {id:'H13',stanza:node('message',{from:'5511900000006:99@hosted',id:'H13',t:'1800000000',sender_lid:'18000000000006:99@lid'},[enc('pkmsg','m')])},
]
// Mapped before each stanza: 5511900000002 (a plain pair) and the PN rows that
// a migration would move (no device lists, so the session-id index decides).
const decodeSetup={mappings:[{pn:'5511900000002@s.whatsapp.net',lid:'18000000000002@lid'}],sessions:{'5511900000003.2':R(32),'5511900000003.0':R(30),'5511900000006.99':R(69),'5511900000006_128.99':R(70)}}
// The row a decrypt uses: the address of the JID it is given, resolved to the
// LID when the PN is mapped by then (libsignal.ts's resolveSignalAddressId,
// which runs inside decryptMessage, after the envelope's mapping is stored).
const wireAddress=async(repo,jid)=>{
 const id=repo.jidToSignalProtocolAddress(jid),[deviceId,device]=id.split('.'),[user,domain]=deviceId.split('_'),d=parseInt(domain||'0')
 if(d===1||d===129)return id
 const lid=await repo.lidMapping.getLIDForPN(`${user}${device!=='0'?`:${device}`:''}@${d===128?'hosted':'s.whatsapp.net'}`)
 return lid?repo.jidToSignalProtocolAddress(lid):id
}
const decode=[]
for(const c of decodeCases){
 const {auth,rows,reads}=authState(),repo=makeLibSignalRepository(auth,silent)
 await repo.lidMapping.storeLIDPNMappings(decodeSetup.mappings)
 for(const [id,v] of Object.entries(decodeSetup.sessions))rows.set(`session/${id}`,structuredClone(v))
 const parts=[],migrations=[]
 const recorder={...repo,lidMapping:repo.lidMapping,
  migrateSession:async(from,to)=>{const r=await repo.migrateSession(from,to);migrations.push({from,to,result:r});return r},
  decryptMessage:async({jid,type})=>{
   // The row upstream's own decryptMessage reads (it then fails on the fake
   // ciphertext), checked against the resolution above.
   const mark=reads.length
   await repo.decryptMessage({jid,type,ciphertext:Buffer.from('33','hex')}).catch(()=>{})
   const read=reads.slice(mark).find(r=>r.startsWith('session/'))?.slice(8)
   const address=await wireAddress(repo,jid)
   if(read!==address)throw new Error(`decryptMessage read ${read}, expected ${address}`)
   parts.push({kind:'direct',type,address});return padded(c.id==='H6'||c.id==='H7'?skdm:text)},
  decryptGroupMessage:async({group,authorJid})=>{parts.push({kind:'group',group,author:authorJid});return padded(text)},
  processSenderKeyDistributionMessage:async()=>{}}
 const toBytes=n=>({...n,...(n.content!==undefined?{content:Array.isArray(n.content)?n.content.map(toBytes):Buffer.from(n.content)}:{})})
 const r=decryptMessageNode(toBytes(c.stanza),ME,ME_LID,recorder,silent,1)
 await r.decrypt()
 const m=r.fullMessage,k=m.key
 const key={remoteJid:k.remoteJid??null,fromMe:k.fromMe??null,participant:k.participant??null,remoteJidAlt:k.remoteJidAlt??null,participantAlt:k.participantAlt??null,addressingMode:k.addressingMode??null}
 const cleaned=structuredClone({key:{...k},message:m.message??null})
 cleanMessage(cleaned,ME,ME_LID)
 decode.push({id:c.id,stanza:JSON.parse(JSON.stringify(c.stanza,(_,v)=>v&&v.type==='Buffer'?{bytes:hex(v.data)}:v)),author:r.author,key,cleaned:{remoteJid:cleaned.key.remoteJid??null,participant:cleaned.key.participant??null},parts,migrations,stub:m.messageStubType??null,mappings:rowsOf(rows,'lid-mapping'),sessions:Object.keys(rowsOf(rows,'session'))})
}

// ---- flows
const receiverJid='100000000001:1@lid'
const bundleOf=creds=>({registrationId:creds.registrationId,identityKey:generateSignalPubKey(creds.signedIdentityKey.public),signedPreKey:{keyId:creds.signedPreKey.keyId,publicKey:generateSignalPubKey(creds.signedPreKey.keyPair.public),signature:creds.signedPreKey.signature}})
const keysOf=creds=>({identity:hex(creds.signedIdentityKey.private),signed:hex(creds.signedPreKey.keyPair.private),signedId:creds.signedPreKey.keyId,signature:hex(creds.signedPreKey.signature),registration:creds.registrationId})
const outcome=async f=>{try{return {ok:hex(await f())}}catch(e){return {error:e.code??e.message}}}
// The peer decrypts a reply on a copy of its state: a peer that had read it
// would ratchet onto our reply's keys, which a Rust replay (with keys of its
// own) can't follow.
const peekReply=async({repo,rows},e)=>{const saved=[...rows].map(([k,v])=>[k,structuredClone(v)]);try{return await outcome(()=>repo.decryptMessage({jid:receiverJid,type:e.type,ciphertext:e.ciphertext}))}finally{rows.clear();for(const [k,v] of saved)rows.set(k,v)}}
async function flow(name,watch,body){
 const receiver=authState(),repo=makeLibSignalRepository(receiver.auth,silent),steps=[]
 // Which chat rows an encrypt wrote: the session it sent on.
 const sessionRows=()=>Object.fromEntries([...receiver.rows].filter(([k])=>k.startsWith('session/')).map(([k,v])=>[k.slice(8),JSON.stringify(v)]))
 const rows=()=>Object.fromEntries(watch.map(j=>{const a=repo.jidToSignalProtocolAddress(j);return [a,receiver.rows.has(`session/${a}`)]}))
 const peers={}
 const ctx={
  async peer(name){const creds=initAuthCreds(),s=authState(creds),r=makeLibSignalRepository(s.auth,silent);await r.injectE2ESession({jid:receiverJid,session:bundleOf(receiver.auth.creds)});peers[name]={repo:r,rows:s.rows}},
  async decrypt(jid,peer,text){const e=await peers[peer].repo.encryptMessage({jid:receiverJid,data:Buffer.from(text)});const expect=await outcome(()=>repo.decryptMessage({jid,...e}));steps.push({op:'decrypt',jid,type:e.type,ciphertext:hex(e.ciphertext),expect,rows:rows()})},
  async encrypt(jid,peer,text){let expect,reply=null;const before=sessionRows();try{const e=await repo.encryptMessage({jid,data:Buffer.from(text)});expect={type:e.type};reply=await peekReply(peers[peer],e)}catch(e){expect={error:e.code??e.message}}const after=sessionRows();const changed=[...new Set([...Object.keys(before),...Object.keys(after)])].filter(id=>before[id]!==after[id]).sort();steps.push({op:'encrypt',jid,text,expect,reply,changed,rows:rows()})},
  async mapping(pn,lid){await repo.lidMapping.storeLIDPNMappings([{pn,lid}]);steps.push({op:'mapping',pn,lid,rows:rows()})},
  async migrate(from,to){let result=null,error=null;try{result=await repo.migrateSession(from,to)}catch(e){error=e.message}steps.push({op:'migrate',from,to,result,error,rows:rows()})},
  deviceList(user,devices){receiver.rows.set(`device-list/${user}`,devices);steps.push({op:'deviceList',user,devices})},
  async validate(jid){const v=await repo.validateSession(jid);steps.push({op:'validate',jid,exists:v.exists})},
 }
 await body(ctx)
 return {name,receiver:keysOf(receiver.auth.creds),steps}
}
const HPN='5511900000001:99@hosted',HLID='18000000000001:99@hosted.lid'
const flows=[]
flows.push(await flow('hosted-device-99-pn-to-lid',[HPN,HLID,'5511900000001@s.whatsapp.net','18000000000001@lid'],async c=>{
 await c.peer('hosted');await c.peer('phone')
 await c.decrypt(HPN,'hosted','hosted pkmsg')
 await c.decrypt('5511900000001@s.whatsapp.net','phone','phone pkmsg')
 await c.encrypt(HPN,'hosted','reply to hosted on PN')
 await c.decrypt(HPN,'hosted','hosted msg on PN')
 await c.migrate('5511900000001@s.whatsapp.net','18000000000001@lid')
 await c.mapping('5511900000001@s.whatsapp.net','18000000000001@lid')
 await c.validate(HPN)
 await c.encrypt(HPN,'hosted','reply before the hosted row moved')
 await c.migrate(HPN,HLID)
 await c.validate(HPN);await c.validate(HLID)
 await c.decrypt(HPN,'hosted','hosted msg after move')
 await c.decrypt(HLID,'hosted','hosted msg on hosted lid')
 await c.encrypt(HPN,'hosted','reply on hosted PN after move')
 await c.encrypt(HLID,'hosted','reply on hosted LID')
 await c.decrypt('5511900000001@s.whatsapp.net','phone','phone msg after move')
 await c.encrypt('18000000000001@lid','phone','reply to the phone')
}))
flows.push(await flow('hosted-device-in-the-device-list',[HPN,HLID,'5511900000001:2@s.whatsapp.net','18000000000001:2@lid'],async c=>{
 await c.peer('hosted');await c.peer('companion')
 await c.decrypt(HPN,'hosted','hosted pkmsg')
 await c.decrypt('5511900000001:2@s.whatsapp.net','companion','companion pkmsg')
 c.deviceList('5511900000001',['0','2','99'])
 await c.migrate('5511900000001:2@s.whatsapp.net','18000000000001:2@lid')
 await c.mapping('5511900000001@s.whatsapp.net','18000000000001@lid')
 await c.decrypt(HPN,'hosted','hosted after one migration')
 await c.decrypt('5511900000001:2@s.whatsapp.net','companion','companion after')
 await c.encrypt(HPN,'hosted','reply to hosted')
}))
flows.push(await flow('live-lid-session-kept',['5511900000002:2@s.whatsapp.net','18000000000002:2@lid'],async c=>{
 await c.peer('old');await c.peer('new')
 await c.decrypt('5511900000002:2@s.whatsapp.net','old','old session on PN')
 await c.decrypt('18000000000002:2@lid','new','new session on LID')
 await c.migrate('5511900000002:2@s.whatsapp.net','18000000000002@lid')
 await c.mapping('5511900000002@s.whatsapp.net','18000000000002@lid')
 await c.decrypt('5511900000002:2@s.whatsapp.net','new','new peer through PN')
 await c.encrypt('5511900000002:2@s.whatsapp.net','new','reply goes to the LID session')
 await c.decrypt('5511900000002:2@s.whatsapp.net','old','old peer again')
}))
flows.push(await flow('no-device-list',['5511900000003@s.whatsapp.net','5511900000003:3@s.whatsapp.net','18000000000003@lid','18000000000003:3@lid'],async c=>{
 await c.peer('phone');await c.peer('companion')
 await c.decrypt('5511900000003@s.whatsapp.net','phone','phone pkmsg')
 await c.decrypt('5511900000003:3@s.whatsapp.net','companion','companion pkmsg')
 await c.migrate('5511900000003:5@s.whatsapp.net','18000000000003:5@lid')
 await c.mapping('5511900000003@s.whatsapp.net','18000000000003@lid')
 await c.decrypt('5511900000003:3@s.whatsapp.net','companion','companion on LID')
 await c.decrypt('18000000000003@lid','phone','phone on LID')
 await c.encrypt('5511900000003:3@s.whatsapp.net','companion','reply to companion')
}))
flows.push(await flow('hosted-lid-first',['18000000000004:99@hosted.lid','5511900000004:99@hosted'],async c=>{
 await c.peer('hosted')
 await c.decrypt('18000000000004:99@hosted.lid','hosted','hosted lid pkmsg')
 await c.encrypt('5511900000004:99@hosted','hosted','no mapping yet')
 await c.mapping('5511900000004@hosted','18000000000004@hosted.lid')
 await c.encrypt('5511900000004:99@hosted','hosted','mapped')
 await c.decrypt('5511900000004:99@hosted','hosted','hosted PN after mapping')
 await c.migrate('5511900000004:99@hosted','18000000000004:99@hosted.lid')
}))
await writeFile('tests/fixtures/hosted.json',JSON.stringify({me:ME,meLid:ME_LID,devices,addresses,mapping,decodeSetup,decode,flows},null,1)+'\n')
console.log(`devices ${devices.length}, addresses ${addresses.length}, mapping ${mapping.length}, decode ${decode.length}, flows ${flows.length}`)
