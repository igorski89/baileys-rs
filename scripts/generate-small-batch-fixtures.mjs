// Roadmap track 5 ("small batch"), from a built, runnable upstream 7.3.1
// checkout (`pnpm install && pnpm build`, so packages/baileys/lib exists):
//   labels:    processSyncAction over label edits decoded from bytes with
//              7.3.1's own codec (2c996f41: list type, state, immutable, order);
//   groups:    extractGroupMetadata's allowAdminReports and
//              extractGroupAdminReports over <reports> answers (9a48f2a4);
//   location:  generateWAMessageFromContent of { requestLocation } (8f3acd03),
//              plain, quoted with a disappearing timer, and with mentions;
//   sidecar:   encryptedStream with fixed media keys over deterministic inputs
//              (1317da6d): the streaming sidecar and the encrypted file's hash;
//   urls:      getUrlFromDirectPath, which the socket's getMediaUrl calls;
//   prekey:    decryptMessageNode with makeLibSignalRepository as a receiver
//              whose one-time pre-key is gone: the stub and the retry reason
//              (a pkmsg in a chat and a status-scoped one), and the same
//              handshake when the pre-key is there. All keys are synthetic.
//   node scripts/generate-small-batch-fixtures.mjs <upstream 7.3.1 checkout>
import {readFile,writeFile} from 'node:fs/promises'
import {resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const root=resolve(process.argv[2]??'../Baileys')
const lib=p=>import(pathToFileURL(resolve(root,'packages/baileys/lib',p)).href)
const {processSyncAction}=await lib('Utils/chat-utils.js')
const {extractGroupMetadata,extractGroupAdminReports}=await lib('Socket/groups.js')
const {generateWAMessageFromContent,generateWAMessageContent}=await lib('Utils/messages.js')
const {encryptedStream,getUrlFromDirectPath}=await lib('Utils/messages-media.js')
const {decryptMessageNode}=await lib('Utils/decode-wa-message.js')
const {makeLibSignalRepository}=await lib('Signal/libsignal.js')
const {addTransactionCapability,initAuthCreds}=await lib('Utils/auth-utils.js')
const {Curve,generateSignalPubKey}=await lib('Utils/crypto.js')
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const hex=b=>Buffer.from(b).toString('hex')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const node=(tag,attrs,content)=>({tag,attrs,...(content?{content}:{})})
const plain=v=>JSON.parse(JSON.stringify(v??null))

// ---- labels
const L=proto.SyncActionValue.LabelEditAction.ListType
const labelActions=[
 {name:'Plain',color:1},
 {name:'Defaults',color:0,predefinedId:0,deleted:false,orderIndex:0,isActive:false,type:L.NONE,isImmutable:false},
 {name:'Favorites',color:3,type:L.FAVORITES,isActive:true,isImmutable:true,orderIndex:5},
 {name:'Unread',type:L.UNREAD,orderIndex:-1,isActive:true},
 {name:'Custom',color:7,predefinedId:4,deleted:true,type:L.CUSTOM,orderIndex:2147483647},
 {type:99},
 {isImmutable:true,muteEndTimeMs:1800000000000},
]
const labels=labelActions.map((labelEditAction,i)=>{
 const bytes=proto.SyncActionValue.encode(proto.SyncActionValue.fromObject({timestamp:1700000000000,labelEditAction})).finish()
 const value=proto.SyncActionValue.decode(bytes)
 const events=[]
 processSyncAction({syncAction:{value},index:['label_edit',String(10+i)],operation:proto.SyncdMutation.SyncdOperation.SET},{emit:(name,data)=>events.push({name,data:plain(data)})},{id:'100:1@s.whatsapp.net'},undefined,silent)
 return {action:hex(bytes),index:['label_edit',String(10+i)],events}
})

// ---- groups
const iq=content=>node('iq',{from:'123-456@g.us',type:'result',id:'1'},content)
const group=(id,extra=[])=>node('group',{id,subject:'Reports',creation:'1700000000',creator:'100@s.whatsapp.net'},[node('participant',{jid:'100@s.whatsapp.net',type:'admin'}),...extra])
const metadata=[
 iq([group('allows',[node('allow_admin_reports',{})])]),
 iq([group('not-allowed',[node('not_allow_admin_reports',{})])]),
 iq([group('unset')]),
].map(n=>({node:n,allowAdminReports:extractGroupMetadata(n).allowAdminReports??null}))
const reporter=(jid,timestamp)=>node('reporter',timestamp===undefined?{jid}:{jid,timestamp})
const reportAnswers=[
 iq([node('reports',{},[
  node('report',{message_id:'3EB0AAA'},[reporter('200@lid','1700000001'),reporter('300@s.whatsapp.net','1700000002')]),
  node('report',{message_id:'3EB0BBB'},[reporter('400@lid')]),
 ])]),
 iq([node('reports',{},[
  node('report',{},[reporter('200@lid','1')]),
  node('report',{message_id:''},[reporter('200@lid','1')]),
  node('report',{message_id:'NOREPORTERS'}),
  node('report',{message_id:'ODD'},[node('reporter',{}),reporter('','5'),reporter('500@lid','abc'),reporter('600@lid','0x10'),reporter('700@lid',' 12 '),reporter('800@lid','1.5'),reporter('900@lid','-3'),node('other',{jid:'1@lid'})]),
 ])]),
 iq([node('reports',{})]),
 iq([]),
 iq([node('other',{},[node('report',{message_id:'X'})])]),
]
const reports=reportAnswers.map(n=>({node:n,reports:plain(extractGroupAdminReports(n))}))

// ---- requestLocation
const userJid='100:1@s.whatsapp.net'
const quoted={key:{remoteJid:'200@s.whatsapp.net',fromMe:false,id:'3EB0QUOTED'},message:{conversation:'where are you?'}}
const location=[]
for(const [options,mentions] of [[{}],[{quoted,ephemeralExpiration:86400}],[{ephemeralExpiration:604800}],[{},['300@s.whatsapp.net','400@lid']]]){
 const content=await generateWAMessageContent({requestLocation:true,...(mentions?{mentions}:{})},{upload:async()=>{throw new Error('no upload')}})
 const msg=generateWAMessageFromContent('200@s.whatsapp.net',content,{userJid,timestamp:new Date(1700000000000),messageId:'3EB0LOCATION',...options})
 location.push({options:{quoted:!!options.quoted,ephemeralExpiration:options.ephemeralExpiration??null},mentions:mentions??null,content:hex(proto.Message.encode(content).finish()),message:hex(proto.Message.encode(msg.message).finish())})
}

// ---- streaming sidecar
const input=n=>{const b=Buffer.alloc(n);for(let i=0;i<n;i++)b[i]=(i*31+7)&255;return b}
const sidecar=[]
let keyByte=1
for(const [type,n] of [['video',0],['video',1],['video',15],['video',16],['video',65504],['video',65519],['video',65520],['video',131072],['video',131077],['video',300000],['audio',0],['audio',100000],['image',100000],['document',70000],['sticker',70000]]){
 const mediaKey=Buffer.alloc(32,keyByte++)
 const out=await encryptedStream(input(n),type,{logger:silent,mediaKey})
 const encrypted=await readFile(out.encFilePath)
 sidecar.push({type,length:n,mediaKey:hex(mediaKey),fileEncSha256:hex(out.fileEncSha256),encryptedLength:encrypted.length,streamingSidecar:out.streamingSidecar?hex(out.streamingSidecar):null})
}

// ---- media URLs
const urls=[['/v/t62/abc?ccb=1',undefined],['/v/t62/abc','media-ams.cdn.whatsapp.net'],['/x','mmg.whatsapp.net:8443'],['//evil.example/x','mmg.whatsapp.net'],['@evil.example/x',undefined],['x',undefined],['/x','evil.example']].map(([path,host])=>{
 try{return {path,host:host??null,url:getUrlFromDirectPath(path,host)}}catch(e){return {path,host:host??null,error:e.message,status:e.output?.statusCode??null}}
})

// ---- missing one-time pre-key
function authState(creds=initAuthCreds()){
 const rows=new Map()
 const auth={creds,keys:{get:async(type,ids)=>{const out={};for(const id of ids){const v=rows.get(`${type}/${id}`);if(v!==null&&v!==undefined)out[id]=v}return out},set:async data=>{for(const [type,entries] of Object.entries(data))for(const [id,v] of Object.entries(entries)){if(v===null||v===undefined)rows.delete(`${type}/${id}`);else rows.set(`${type}/${id}`,v)}}}}
 auth.keys=addTransactionCapability(auth.keys,silent,{maxCommitRetries:1,delayBetweenTriesMs:0})
 return {auth,rows}
}
const ME='100000000001:7@s.whatsapp.net',ME_LID='100000000001:1@lid',SENDER='200000000002:2@lid'
const keysOf=creds=>({identity:hex(creds.signedIdentityKey.private),signed:hex(creds.signedPreKey.keyPair.private),signedId:creds.signedPreKey.keyId,signature:hex(creds.signedPreKey.signature),registration:creds.registrationId})
const bundleOf=(creds,preKey)=>({registrationId:creds.registrationId,identityKey:generateSignalPubKey(creds.signedIdentityKey.public),signedPreKey:{keyId:creds.signedPreKey.keyId,publicKey:generateSignalPubKey(creds.signedPreKey.keyPair.public),signature:creds.signedPreKey.signature},...(preKey?{preKey}:{})})
const prekey=[]
for(const [name,from,scope,kept] of [['chat',SENDER,null,false],['status','status@broadcast','status',false],['chat-with-prekey',SENDER,null,true]]){
 const receiver=authState(),repo=makeLibSignalRepository(receiver.auth,silent)
 const sender=authState(),send=makeLibSignalRepository(sender.auth,silent)
 const pre=Curve.generateKeyPair()
 if(kept)receiver.rows.set('pre-key/1',pre)
 await send.injectE2ESession({jid:ME_LID,session:bundleOf(receiver.auth.creds,{keyId:1,publicKey:generateSignalPubKey(pre.public)})})
 const plaintext=proto.Message.encode({conversation:`handshake ${name}`}).finish()
 const padded=Buffer.concat([plaintext,Buffer.alloc(3,3)])
 const enc=await send.encryptMessage({jid:ME_LID,data:padded})
 const attrs=from==='status@broadcast'?{from,participant:SENDER,id:`PK-${name}`,t:'1700000000'}:{from,id:`PK-${name}`,t:'1700000000'}
 const stanza=node('message',attrs,[node('enc',{type:enc.type,v:'2'},enc.ciphertext),...(scope?[node('meta',{session_scope:scope})]:[])])
 const r=decryptMessageNode(stanza,ME,ME_LID,repo,silent,1)
 await r.decrypt()
 const m=r.fullMessage
 prekey.push({name,receiver:keysOf(receiver.auth.creds),prekeyPrivate:kept?hex(pre.private):null,stanza:{tag:stanza.tag,attrs:stanza.attrs,type:enc.type,ciphertext:hex(enc.ciphertext),scope},stubType:m.messageStubType??null,stubParameters:m.messageStubParameters??null,retryReason:r.getRetryReason()??null,message:m.message?hex(proto.Message.encode(m.message).finish()):null,prekeyLeft:receiver.rows.has('pre-key/1')})
}

await writeFile('tests/fixtures/small_batch.json',JSON.stringify({labels,metadata,reports,location,sidecar,urls,me:ME,meLid:ME_LID,prekey},null,1)+'\n')
console.log(`labels ${labels.length}, metadata ${metadata.length}, reports ${reports.length}, location ${location.length}, sidecar ${sidecar.length}, urls ${urls.length}, prekey ${prekey.length}`)
