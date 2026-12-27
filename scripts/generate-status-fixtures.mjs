// Statuses on receive (roadmap track 4), from a built, runnable upstream 7.3.1
// checkout (`pnpm install && pnpm build`, so packages/baileys/lib exists):
//   scope:    getStatusSessionScope over stanza shapes, modes 0 to 3;
//   stanza:   isGroupStatusStanza;
//   wrapper:  hasGroupStatusWrapper and isGroupStatusMessage over messages;
//   mention:  getStatusMention over messages;
//   decode:   decryptMessageNode over <plaintext> stanzas (no crypto): the key,
//             statusKind, isGroupStatus and the stub, in receiver mode;
//   sessions: makeLibSignalRepository as the receiver of status-scoped and chat
//             ciphertexts that upstream repositories sent (the flows of
//             __tests__/Signal/status-session.test.ts): each step's outcome and
//             which session rows exist afterwards. The receiver's keys are
//             recorded so a Rust store can be set up with them; all keys are
//             synthetic and made for this run.
//   node scripts/generate-status-fixtures.mjs <upstream 7.3.1 checkout>
import {writeFile} from 'node:fs/promises'
import {resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const root=resolve(process.argv[2]??'../Baileys')
const lib=p=>import(pathToFileURL(resolve(root,'packages/baileys/lib',p)).href)
const {getStatusSessionScope,decryptMessageNode}=await lib('Utils/decode-wa-message.js')
const {isGroupStatusStanza,hasGroupStatusWrapper,isGroupStatusMessage,getStatusMention}=await lib('Utils/group-status.js')
const {makeLibSignalRepository}=await lib('Signal/libsignal.js')
const {addTransactionCapability,initAuthCreds}=await lib('Utils/auth-utils.js')
const {Curve,generateSignalPubKey}=await lib('Utils/crypto.js')
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const hex=b=>Buffer.from(b).toString('hex')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const M=m=>hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
const node=(tag,attrs,content)=>({tag,attrs,...(content?{content}:{})})

// ---- scope
const G='120363000000000001@g.us',ME='100000000001:7@s.whatsapp.net',ME_LID='900000000001:7@lid'
const C_LID='200000000002:2@lid',C_PN='200000000002:2@s.whatsapp.net'
const scopeStanzas=[
 node('message',{from:'status@broadcast',participant:C_LID,id:'S1'}),
 node('message',{from:'status@broadcast',participant:C_LID,id:'S2'},[node('meta',{session_scope:'status'})]),
 node('status',{from:'status@broadcast',participant:C_LID,id:'S3'},[node('meta',{session_scope:'status'})]),
 node('message',{from:'status@broadcast',participant:C_LID,id:'S4'},[node('meta',{session_scope:'chat'})]),
 node('status',{from:G,participant:C_LID,id:'S5'},[node('meta',{session_scope:'status'})]),
 node('status',{from:G,participant:C_LID,id:'S6'}),
 node('message',{from:G,participant:C_LID,id:'S7'},[node('meta',{session_scope:'status'})]),
 node('message',{from:C_LID,id:'S8'},[node('meta',{session_scope:'status'})]),
 node('status',{from:'120363000000000002@newsletter',id:'S9'},[node('meta',{session_scope:'status'})]),
 node('message',{id:'S10'},[node('meta',{session_scope:'status'})]),
 node('message',{from:'status@broadcast',participant:C_LID,id:'S11'},[node('enc',{type:'pkmsg'}),node('meta',{session_scope:'status'})]),
]
const scope=scopeStanzas.map(stanza=>({stanza,modes:[0,1,2,3].map(m=>getStatusSessionScope(stanza,m)??null)}))
// ---- isGroupStatusStanza
const stanzaCases=[
 node('status',{from:G}),node('message',{from:G}),
 node('message',{from:G},[node('meta',{is_group_status:'true'})]),
 node('message',{from:G},[node('meta',{is_group_status:'false'})]),
 node('message',{from:'status@broadcast'},[node('meta',{is_group_status:'true'})]),
 node('status',{from:'status@broadcast'}),node('status',{from:C_LID}),node('status',{}),
]
const stanza=stanzaCases.map(s=>({stanza:s,group:isGroupStatusStanza(s)}))
// ---- wrappers and mentions
const post={groupStatusMessageV2:{message:{extendedTextMessage:{text:'post',contextInfo:{isGroupStatus:true}}}}}
const statusKey={remoteJid:'status@broadcast',fromMe:false,id:'3EB0STATUS',participant:C_LID}
const mention=(field,type=25,key=statusKey)=>({[field]:{message:{protocolMessage:{key,type}}}})
const messages=[
 post,{groupStatusMessageV2:{}},{groupStatusMessage:{message:{conversation:'v1'}}},{groupStatusMessage:{}},
 {conversation:'plain'},{reactionMessage:{key:{id:'X'},text:'👍'}},{ephemeralMessage:{message:post}},
 mention('statusMentionMessage'),mention('groupStatusMentionMessage'),mention('statusMentionMessage',0),
 {...mention('groupStatusMentionMessage',0),...mention('statusMentionMessage')},
 {groupStatusMentionMessage:{message:{conversation:'x'}},...mention('statusMentionMessage')},
 mention('statusMentionMessage',25,{id:'ONLYID'}),mention('statusMentionMessage',25,null),
]
const wrapper=messages.map(m=>{const decoded=proto.Message.decode(Buffer.from(M(m),'hex'));return {message:M(m),wrapper:hasGroupStatusWrapper(decoded),flagged:isGroupStatusMessage({isGroupStatus:true,message:decoded}),unflagged:isGroupStatusMessage({message:decoded})}})
const mentionOut=messages.map(m=>{const r=getStatusMention(proto.Message.decode(Buffer.from(M(m),'hex')));return {message:M(m),mention:r?{statusId:r.statusId??null,statusKey:r.statusKey?hex(proto.MessageKey.encode(r.statusKey).finish()):null,isGroupMention:r.isGroupMention}:null}})
// ---- decode (plaintext children, receiver mode)
const pt=m=>node('plaintext',{},Buffer.from(M(m),'hex'))
const text={conversation:'hello'}
const decodeStanzas=[
 node('message',{from:'status@broadcast',participant:C_LID,participant_pn:C_PN,id:'D1',t:'1800000000',notify:'Contact'},[pt(text)]),
 node('status',{from:'status@broadcast',participant:C_PN,participant_lid:C_LID,id:'D2',t:'1800000000'},[pt(text)]),
 node('message',{from:'status@broadcast',participant:ME_LID,id:'D3',t:'1800000000'},[pt(text)]),
 node('message',{from:'status@broadcast',participant:ME,id:'D4',t:'1800000000'},[pt(text)]),
 node('status',{from:G,participant:C_LID,participant_pn:C_PN,id:'D5',t:'1800000000'},[pt(post)]),
 node('message',{from:G,participant:C_LID,id:'D6',t:'1800000000',type:'reaction'},[node('meta',{is_group_status:'true'}),pt({reactionMessage:{key:{remoteJid:G,id:'D5',participant:C_LID},text:'🔥'}})]),
 node('message',{from:G,participant:C_LID,id:'D7',t:'1800000000'},[pt(post)]),
 node('message',{from:G,participant:C_LID,id:'D8',t:'1800000000'},[pt({groupStatusMessage:{message:{conversation:'v1'}}})]),
 node('message',{from:G,participant:C_LID,id:'D9',t:'1800000000'},[pt(text)]),
 node('status',{from:'120363000000000002@newsletter',id:'D10',t:'1800000000'},[pt(text)]),
 node('message',{from:C_LID,id:'D11',t:'1800000000'},[pt(post)]),
 node('status',{from:C_LID,id:'D12',t:'1800000000'},[pt(text)]),
 node('message',{from:C_LID,id:'D13',t:'1800000000'},[node('meta',{is_status_mention:'true'}),pt(mention('statusMentionMessage'))]),
 node('status',{from:G,participant:C_LID,id:'D14',t:'1800000000'}),
 node('message',{from:'status@broadcast',participant:C_LID,id:'D15',t:'1800000000',type:'reaction'},[node('meta',{content_type:'add_on'}),pt({reactionMessage:{key:{remoteJid:'status@broadcast',fromMe:false,id:'3EB0MINE',participant:ME_LID},text:'😍'}}),node('enc',{v:'2',type:'skmsg'})]),
 node('message',{from:G,participant:ME_LID,id:'D16',t:'1800000000'},[pt(post)]),
 // a status reaction whose empty skmsg <enc> carries bytes (none at all is skipped, D15)
 node('message',{from:'status@broadcast',participant:C_LID,id:'D17',t:'1800000000',type:'reaction'},[node('meta',{content_type:'add_on'}),pt({reactionMessage:{key:{remoteJid:'status@broadcast',fromMe:false,id:'3EB0MINE',participant:ME_LID},text:'😍'}}),node('enc',{v:'2',type:'skmsg'},Buffer.alloc(0))]),
]
const toBytes=n=>({...n,...(n.content?{content:Array.isArray(n.content)?n.content.map(toBytes):Buffer.from(n.content)}:{})})
// Only D17's empty skmsg reaches the repository: no sender key, as for a status we have none for.
const repoStub={lidMapping:{getLIDForPN:async()=>null,getPNForLID:async()=>null,storeLIDPNMappings:async()=>{}},migrateSession:async()=>({}),decryptGroupMessage:async()=>{throw new Error('No sender key')},processSenderKeyDistributionMessage:async()=>{}}
const decode=[]
for(const s of decodeStanzas){
 const r=decryptMessageNode(toBytes(s),ME,ME_LID,repoStub,silent,1)
 await r.decrypt()
 const m=r.fullMessage,k=m.key
 decode.push({stanza:JSON.parse(JSON.stringify(s,(key,v)=>v&&v.type==='Buffer'?{bytes:hex(v.data)}:v)),key:{remoteJid:k.remoteJid??null,fromMe:k.fromMe??null,id:k.id??null,participant:k.participant??null,remoteJidAlt:k.remoteJidAlt??null,participantAlt:k.participantAlt??null,addressingMode:k.addressingMode??null},statusKind:m.statusKind??null,isGroupStatus:m.isGroupStatus??null,stubType:m.messageStubType??null,stubParameters:m.messageStubParameters??null,message:m.message?hex(proto.Message.encode(m.message).finish()):null})
}
// ---- sessions
function authState(creds=initAuthCreds()){
 const rows=new Map()
 const auth={creds,keys:{get:async(type,ids)=>{const out={};for(const id of ids){const v=rows.get(`${type}/${id}`);if(v!==null&&v!==undefined)out[id]=v}return out},set:async data=>{for(const [type,entries] of Object.entries(data))for(const [id,v] of Object.entries(entries)){if(v===null||v===undefined)rows.delete(`${type}/${id}`);else rows.set(`${type}/${id}`,v)}}}}
 auth.keys=addTransactionCapability(auth.keys,silent,{maxCommitRetries:1,delayBetweenTriesMs:0})
 return {auth,rows}
}
const receiverJid='100000000001:1@lid'
const bundleOf=(creds,preKey)=>({registrationId:creds.registrationId,identityKey:generateSignalPubKey(creds.signedIdentityKey.public),signedPreKey:{keyId:creds.signedPreKey.keyId,publicKey:generateSignalPubKey(creds.signedPreKey.keyPair.public),signature:creds.signedPreKey.signature},...(preKey?{preKey}:{})})
const keysOf=creds=>({identity:hex(creds.signedIdentityKey.private),signed:hex(creds.signedPreKey.keyPair.private),signedId:creds.signedPreKey.keyId,signature:hex(creds.signedPreKey.signature),registration:creds.registrationId})
async function flow(name,body){
 const receiver=authState(),repo=makeLibSignalRepository(receiver.auth,silent),steps=[]
 const rowsOf=jids=>Object.fromEntries(jids.map(j=>{const a=repo.jidToSignalProtocolAddress(j);return [a,{chat:receiver.rows.has(`session/${a}`),status:receiver.rows.has(`session/${a}_status`),identity:receiver.rows.has(`identity-key/${a}`)?hex(receiver.rows.get(`identity-key/${a}`)):null}]}))
 const ctx={receiver,repo,steps,rowsOf,
  sender(creds){const s=authState(creds);return makeLibSignalRepository(s.auth,silent)},
  // as upstream's test does, later handshakes reuse the first key pair under new ids
  async prekey(id,reuse){const k=reuse??Curve.generateKeyPair();receiver.rows.set(`pre-key/${id}`,k);steps.push({op:'prekey',id,private:hex(k.private)});return k},
  async decrypt(jid,enc,scope,watch){let expect;try{expect={ok:hex(await repo.decryptMessage({jid,...enc,...(scope?{sessionScope:scope}:{})}))}}catch(e){expect={error:e.code??e.message}}steps.push({op:'decrypt',jid,type:enc.type,ciphertext:hex(enc.ciphertext),scope:scope??null,expect,rows:rowsOf(watch??[jid])});return expect},
  identity(jid,key){receiver.rows.set(`identity-key/${repo.jidToSignalProtocolAddress(jid)}`,key);steps.push({op:'identity',address:repo.jidToSignalProtocolAddress(jid),key:hex(key)})},
  statusRow(jid){const a=repo.jidToSignalProtocolAddress(jid);receiver.rows.set(`session/${a}_status`,{_sessions:{},version:'v1'});steps.push({op:'statusRow',address:a})},
  deviceList(user,devices){receiver.rows.set(`device-list/${user}`,devices);steps.push({op:'deviceList',user,devices})},
  async mapping(pn,lid){await repo.lidMapping.storeLIDPNMappings([{pn,lid}]);steps.push({op:'mapping',pn,lid})},
  async migrate(from,to,watch){const result=await repo.migrateSession(from,to);steps.push({op:'migrate',from,to,result,rows:rowsOf(watch)})},
  async del(jids,scope,watch){await repo.deleteSession(jids,scope);steps.push({op:'delete',jids,scope:scope??null,rows:rowsOf(watch)})},
  snapshot(jid,base){const row=receiver.rows.get(`session/${repo.jidToSignalProtocolAddress(jid)}`);const s=row?._sessions??{};const entries=Object.fromEntries(Object.entries(s).map(([k,v])=>[k,v.indexInfo.closed===-1?'open':'closed']));steps.push({op:'entries',address:repo.jidToSignalProtocolAddress(jid),entries,...(base?{base}:{})})},
 }
 await body(ctx)
 return {name,receiver:keysOf(receiver.auth.creds),steps}
}
const sessions=[]
// alternating chat and status ratchets from one identity, then migration and deletion
sessions.push(await flow('alternating',async c=>{
 const sender=initAuthCreds(),repos=[c.sender(sender),c.sender(sender)],creds=c.receiver.auth.creds
 for(const r of repos)await r.injectE2ESession({jid:receiverJid,session:bundleOf(creds)})
 const pn='200000000002:2@s.whatsapp.net',lid='300000000003:2@lid'
 for(let i=0;i<4;i++){const enc=await repos[i%2].encryptMessage({jid:receiverJid,data:Buffer.from(`authored ${i}`)});await c.decrypt(pn,enc,i%2?'status':undefined)}
 c.deviceList('200000000002',['2'])
 await c.migrate(pn,lid,[pn,lid])
 await c.mapping(pn,lid)
 // a status ratchet continues on the LID after the move
 const enc=await repos[1].encryptMessage({jid:receiverJid,data:Buffer.from('after move')});await c.decrypt(pn,enc,'status',[pn,lid])
 await c.del([pn],'status',[pn,lid])
 await c.del([pn],undefined,[pn,lid])
}))
// a status the sender built on the chat session it began with one-time pre-key 1
async function onPreKey(c){
 const sender=initAuthCreds(),send=c.sender(sender),creds=c.receiver.auth.creds,jid='200000000002:2@lid'
 const pre=await c.prekey(1)
 const establish=(id=1)=>send.injectE2ESession({jid:receiverJid,session:bundleOf(creds,{keyId:id,publicKey:generateSignalPubKey(pre.public)})})
 await establish()
 const msg=t=>send.encryptMessage({jid:receiverJid,data:Buffer.from(t)})
 await c.decrypt(jid,await msg('chat opening'))
 return {jid,msg,establish,pre,sender}
}
sessions.push(await flow('handshake-on-chat',async c=>{const {jid,msg}=await onPreKey(c);await c.decrypt(jid,await msg('status on chat session'),'status');await c.decrypt(jid,await msg('chat after status'))}))
sessions.push(await flow('handshake-other-base',async c=>{const {jid,msg,establish}=await onPreKey(c);await establish();await c.decrypt(jid,await msg('status on new handshake'),'status')}))
sessions.push(await flow('handshake-beside-status-row',async c=>{const {jid,msg}=await onPreKey(c);c.statusRow(jid);await c.decrypt(jid,await msg('status beside a status row'),'status')}))
sessions.push(await flow('archived',async c=>{
 const {jid,msg,establish,pre}=await onPreKey(c)
 const delayed=await msg('delayed status')
 const base=Buffer.from(proto.PreKeySignalMessage.decode(delayed.ciphertext.subarray(1)).baseKey).toString('base64')
 for(const id of [2,3]){await c.prekey(id,pre);await establish(id);await c.decrypt(jid,await msg('new current chat'))}
 c.snapshot(jid,base)
 await c.decrypt(jid,delayed,'status')
 c.snapshot(jid,base)
 await c.decrypt(jid,delayed,'status')
 await c.decrypt(jid,await msg('next DM'))
 c.snapshot(jid,base)
}))
sessions.push(await flow('archived-other-identity',async c=>{
 const {jid,msg,establish,pre}=await onPreKey(c)
 const delayed=await msg('delayed status')
 await c.prekey(2,pre);await establish(2);await c.decrypt(jid,await msg('current chat'))
 c.identity(jid,generateSignalPubKey(Curve.generateKeyPair().public))
 c.snapshot(jid)
 await c.decrypt(jid,delayed,'status')
 c.snapshot(jid)
}))
sessions.push(await flow('identity-replaced-by-status',async c=>{
 const sender=initAuthCreds(),peer=c.sender(sender),jid='200000000002:2@lid'
 await peer.injectE2ESession({jid:receiverJid,session:bundleOf(c.receiver.auth.creds)})
 // a chat session with an older identity of the peer
 const old=initAuthCreds(),oldPeer=c.sender(old)
 await oldPeer.injectE2ESession({jid:receiverJid,session:bundleOf(c.receiver.auth.creds)})
 await c.decrypt(jid,await oldPeer.encryptMessage({jid:receiverJid,data:Buffer.from('old identity chat')}))
 await c.decrypt(jid,await peer.encryptMessage({jid:receiverJid,data:Buffer.from('replacement status')}),'status')
}))
sessions.push(await flow('identity-replaced-by-chat',async c=>{
 const sender=initAuthCreds(),peer=c.sender(sender),jid='200000000002:2@lid'
 await peer.injectE2ESession({jid:receiverJid,session:bundleOf(c.receiver.auth.creds)})
 await c.decrypt(jid,await peer.encryptMessage({jid:receiverJid,data:Buffer.from('status first')}),'status')
 const other=initAuthCreds(),otherPeer=c.sender(other)
 await otherPeer.injectE2ESession({jid:receiverJid,session:bundleOf(c.receiver.auth.creds)})
 await c.decrypt(jid,await otherPeer.encryptMessage({jid:receiverJid,data:Buffer.from('new identity chat')}))
}))
sessions.push(await flow('status-migrates-without-device-list',async c=>{
 const peer=c.sender(initAuthCreds()),pn='200000000002:2@s.whatsapp.net',lid='300000000003:2@lid'
 await peer.injectE2ESession({jid:receiverJid,session:bundleOf(c.receiver.auth.creds)})
 await c.decrypt(pn,await peer.encryptMessage({jid:receiverJid,data:Buffer.from('received status')}),'status',[pn,lid])
 await c.mapping(pn,lid)
 await c.migrate(pn,lid,[pn,lid])
}))
await writeFile('tests/fixtures/statuses.json',JSON.stringify({scope,stanza,wrapper,mention:mentionOut,decode,me:ME,meLid:ME_LID,sessions},null,1)+'\n')
console.log(`scope ${scope.length}, stanza ${stanza.length}, wrapper ${wrapper.length}, decode ${decode.length}, session flows ${sessions.length}`)
