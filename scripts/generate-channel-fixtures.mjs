// Channels (roadmap track 6), from a built, runnable upstream 7.3.1 checkout
// (`pnpm install && pnpm build`, so packages/baileys/lib exists):
//   send:    makeMessagesRecvSocket's sendMessage and relayMessage to a channel,
//            with the newsletter socket underneath replaced by a stub, as
//            upstream's __tests__/Socket/newsletter-media.test.ts does: every
//            stanza sent, the upload of channel media (the URL and media type;
//            uploads go through a mocked fetch), what the call returns or the
//            error it throws, and the messages.update events. Each case is a
//            list of operations run in order on one socket; the server's acks
//            come after each send has returned, as from a real server.
//   receive: decryptMessageNode over <plaintext> stanzas from a channel (posts,
//            edits and deletes in the shapes the server could use, reactions).
//   node scripts/generate-channel-fixtures.mjs <upstream 7.3.1 checkout>
import {registerHooks,syncBuiltinESMExports} from 'node:module'
import crypto from 'node:crypto'
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {setImmediate as tick} from 'node:timers/promises'
const root=resolve(process.argv[2]??'../Baileys'),libDir=resolve(root,'packages/baileys/lib')
const lib=p=>pathToFileURL(resolve(libDir,p)).href
const NOW=1700000000000;Date.now=()=>NOW
// Message secrets (and anything else random) are 0x07 bytes, so every run writes the same file.
crypto.randomBytes=n=>Buffer.alloc(n,7);syncBuiltinESMExports()
const temp=await mkdtemp(join(tmpdir(),'baileys-channels-'))
try{
// The stub newsletter socket of upstream's test, driven through globalThis.__channel.
const stub=join(temp,'newsletter-stub.mjs')
await writeFile(stub,`import {EventEmitter} from 'node:events'
import {makeKeyedMutex} from ${JSON.stringify(lib('Utils/make-mutex.js'))}
export const makeNewsletterSocket=()=>{const h=globalThis.__channel;h.ev=new EventEmitter();h.ws=new EventEmitter();return {
 authState:{creds:{me:{id:'1234567890@s.whatsapp.net'}},keys:{get:async()=>({})}},ev:h.ev,messageMutex:makeKeyedMutex(),
 upsertMessage:async()=>{},ws:h.ws,signalRepository:{lidMapping:{getLIDForPN:async()=>null}},
 refreshMediaConn:async()=>({auth:'test-auth',ttl:60,hosts:[{hostname:'upload.example.test',maxContentLengthBytes:1024}],fetchDate:new Date()}),
 registerSocketEndHandler:f=>h.ends.push(f),registerConnectionEndHandler:f=>h.ends.push(f),
 sendNode:async n=>h.sendNode(n),messageSecretStore:{remember(){},get:async()=>undefined}}}`)
registerHooks({resolve(specifier,context,next){
 if(specifier==='./newsletter.js'&&context.parentURL?.endsWith('/Socket/messages-send.js'))return {url:pathToFileURL(stub).href,shortCircuit:true}
 return next(specifier,context)}})
const {DEFAULT_CONNECTION_CONFIG}=await import(lib('Defaults/index.js'))
const {makeMessagesRecvSocket}=await import(lib('Socket/messages-recv.js'))
const {encodeBinaryNode}=await import(lib('WABinary/encode.js'))
const {decryptMessageNode}=await import(lib('Utils/decode-wa-message.js'))
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const hex=b=>Buffer.from(b).toString('hex')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const node=n=>hex(encodeBinaryNode(n))
const CH='1234567890@newsletter',OTHER='9876543210@newsletter'
const media={type:'Buffer',data:Buffer.from('newsletter media').toString('base64')}
// JSON content -> what sendMessage takes: buffers in BufferJSON form become Buffers.
const revive=v=>Array.isArray(v)?v.map(revive):v&&typeof v==='object'?(v.type==='Buffer'&&typeof v.data==='string'?Buffer.from(v.data,'base64'):Object.fromEntries(Object.entries(v).map(([k,x])=>[k,revive(x)]))):v
const upstreamOptions=o=>{const r={...revive(o)};if(typeof r.timestamp==='number')r.timestamp=new Date(r.timestamp);return r}
const TS=1700000000000
const keyJson=k=>k&&Object.fromEntries(Object.entries(k).filter(([,v])=>v!==undefined&&v!==null))
async function scenario(name,ops,{patch,upload}={}){
 const h=globalThis.__channel={ends:[],sent:[],uploads:[],events:[]}
 let pendingReplies=[]
 h.sendNode=async n=>{h.sent.push(n);const r=pendingReplies.shift();if(r)setTimeout(()=>h.ws.emit('CB:ack,class:message',{tag:'ack',attrs:{from:n.attrs.to,id:n.attrs.id,class:'message',...r}}),5)}
 globalThis.Deno={}
 globalThis.fetch=async(url,init)=>{const body=Buffer.from(await new Response(init?.body).arrayBuffer());h.uploads.push({url:String(url),body:hex(body)});return Response.json(upload??{direct_path:'/media/example',handle:'upload-handle'})}
 const sock=makeMessagesRecvSocket({...DEFAULT_CONNECTION_CONFIG,emitOwnEvents:false,defaultQueryTimeoutMs:400,logger:silent,...(patch?{patchMessageBeforeSending:patch}:{})})
 sock.ev.on('messages.update',u=>h.events.push(u.map(({key,update})=>({key:keyJson(key),update:{...update,...(update.key?{key:keyJson(update.key)}:{})}}))))
 const steps=[]
 for(const op of ops){
  const before={sent:h.sent.length,uploads:h.uploads.length,events:h.events.length}
  pendingReplies=[...(op.replies??[])]
  let result
  try{
   let out
   if(op.op==='send')out=await sock.sendMessage(op.jid,revive(op.content),upstreamOptions(op.options??{}))
   else if(op.op==='relay')out=await sock.relayMessage(op.jid,proto.Message.decode(Buffer.from(op.message,'hex')),op.options??{})
   else if(op.op==='ack'){h.ws.emit('CB:ack,class:message',{tag:'ack',attrs:op.attrs})}
   result={ok:true,...(out&&typeof out==='object'?{message:hex(proto.WebMessageInfo.encode(out).finish()),status:out.status??null,serverId:out.key?.server_id??null}:{})}
  }catch(e){result={ok:false,status:e?.output?.statusCode??null,error:e.message}}
  await new Promise(r=>setTimeout(r,30));await tick()
  steps.push({...op,result,stanzas:h.sent.slice(before.sent).map(node),uploads:h.uploads.slice(before.uploads),events:h.events.slice(before.events)})
 }
 for(const f of h.ends)f()
 return {name,...(patch?{patch:patch.fixture}:{}),...(upload?{upload}:{}),steps}
}
const send=(content,options={},replies)=>({op:'send',jid:CH,content,options:{timestamp:TS,...options},...(replies?{replies}:{})})
const sendTo=(jid,content,options={},replies)=>({op:'send',jid,content,options:{timestamp:TS,...options},...(replies?{replies}:{})})
const relay=(message,options={})=>({op:'relay',jid:CH,message:hex(proto.Message.encode(proto.Message.fromObject(message)).finish()),options})
const ack=attrs=>({op:'ack',attrs:{from:CH,class:'message',...attrs}})
const send_cases=[]
const add=async(...a)=>send_cases.push(await scenario(...a))
// publishing
for(const [type,content] of [['image',{image:media}],['ptt',{audio:media,ptt:true}],['audio',{audio:media}],['video',{video:media}],['gif',{video:media,gifPlayback:true}],['ptv',{video:media,ptv:true}],['document',{document:media,mimetype:'application/pdf'}],['sticker',{sticker:media}]])
 await add(`media ${type}`,[send(content,{messageId:'newsletter-id'},[{}])])
await add('media with server thumbnail',[send({image:media},{messageId:'newsletter-id'},[{}])],{upload:{direct_path:'/media/example',handle:'upload-handle',thumbnail_info:{thumbnail_direct_path:'/thumb/example',thumbnail_sha256:Buffer.from('t'.repeat(32)).toString('base64')}}})
for(const [type,content] of [['video',{video:media}],['document',{document:media,mimetype:'application/pdf'}],['sticker',{sticker:media}]])
 await add(`media ${type} with server thumbnail`,[send(content,{messageId:'newsletter-id'},[{}])],{upload:{direct_path:'/media/example',handle:'upload-handle',thumbnail_info:{thumbnail_direct_path:'/thumb/example',thumbnail_sha256:Buffer.from('t'.repeat(32)).toString('base64')}}})
await add('media without handle',[send({image:media},{messageId:'newsletter-id'},[{}])],{upload:{direct_path:'/media/example'}})
await add('text',[send({text:'Channel update'},{messageId:'newsletter-id'},[{}])])
await add('poll',[send({poll:{name:'Next update?',values:['Today','Tomorrow']}},{messageId:'newsletter-id'},[{}])])
await add('subscriber-only text',[send({text:'Subscriber update'},{messageId:'newsletter-id',newsletterSubscriberOnly:true},[{}])])
await add('subscriber-only media',[send({image:media},{messageId:'newsletter-id',newsletterSubscriberOnly:true},[{}])])
await add('location',[send({location:{degreesLatitude:1,degreesLongitude:2}},{messageId:'newsletter-id',newsletterSubscriberOnly:true},[{}])])
await add('link preview',[send({text:'https://example.test/post',linkPreview:{'canonical-url':'https://example.test/post','matched-text':'https://example.test/post',title:'Channel link'}},{messageId:'url-id'},[{}])])
await add('quote of the channel',[send({text:'Follow-up reply'},{messageId:'reply-id',quoted:{key:{remoteJid:CH,id:'original-id',fromMe:true},message:{extendedTextMessage:{text:'Original channel post'}}}},[{}])])
await add('quote of another chat',[send({text:'Follow-up reply'},{messageId:'reply-id',quoted:{key:{remoteJid:'200@s.whatsapp.net',id:'original-id',fromMe:false},message:{conversation:'Elsewhere'}}},[{}])])
await add('quote without a chat',[send({text:'Follow-up reply'},{messageId:'reply-id',quoted:{key:{id:'original-id',fromMe:false,participant:'200@s.whatsapp.net'},message:{conversation:'No chat'}}},[{}])])
await add('relay image poll subscriber-only',[relay({pollCreationMessageV3:{name:'Which photo?',selectableOptionsCount:1,pollContentType:2,options:[{optionName:'First',optionHash:'first'},{optionName:'Second',optionHash:'second'}]}},{messageId:'relay-id',newsletterSubscriberOnly:true})])
for(const sub of [false,true])await add(`relay poll result subscriber-only=${sub}`,[relay({pollResultSnapshotMessage:{name:'Poll results'}},{messageId:'relay-id',newsletterSubscriberOnly:sub})])
const assoc=(type,m)=>({...m,messageContextInfo:{messageAssociation:{associationType:type,parentMessageKey:{remoteJid:CH,fromMe:true,id:'parent'}}}})
for(const type of [7,10,5,19,1])await add(`relay associated image ${type}`,[relay(assoc(type,{imageMessage:{directPath:'/media/example'}}),{messageId:'relay-id'})])
await add('relay associated text',[relay(assoc(7,{extendedTextMessage:{text:'x'}}),{messageId:'relay-id'})])
for(const matched of [' ','https://example.test/x'])await add(`relay text matched ${JSON.stringify(matched)}`,[relay({extendedTextMessage:{text:'see https://example.test/x',matchedText:matched}},{messageId:'relay-id'})])
await add('relay media without handle',[relay({imageMessage:{directPath:'/media/example'}},{messageId:'relay-id'})])
await add('relay with extra attributes',[relay({imageMessage:{directPath:'/media/example'}},{messageId:'relay-id',additionalAttributes:{media_id:'relay-override',custom:'value'}})])
// the publish ACK
await add('publish ack updates the post and enables delete',[
 send({text:'Channel update'},{messageId:'post-id'}),
 send({delete:{remoteJid:CH,id:'post-id',fromMe:true}},{messageId:'delete-id'}),
 ack({id:'post-id',server_id:'123',t:'1700000000'}),
 sendTo(OTHER,{delete:{remoteJid:CH,id:'post-id',fromMe:true}},{messageId:'delete-id'}),
 send({delete:{remoteJid:CH,id:'post-id',fromMe:true}},{messageId:'delete-id'},[{}]),
])
await add('publish ack without server id',[send({text:'Channel update'},{messageId:'post-id'},[{}]),send({delete:{remoteJid:CH,id:'post-id',fromMe:true}},{messageId:'delete-id'})])
await add('reusing a post id forgets its server id',[send({text:'First'},{messageId:'post-id'},[{server_id:'123'}]),send({text:'Second'},{messageId:'post-id'}),send({delete:{remoteJid:CH,id:'post-id',fromMe:true}},{messageId:'delete-id'})])
await add('error ack on a post',[send({text:'Channel update'},{messageId:'post-id'},[{error:'479'}])])
// edits and deletes
await add('edit text without server id',[send({text:'Edited channel update',edit:{remoteJid:CH,id:'original-id',fromMe:true}},{messageId:'edit-id'},[{}])])
await add('edit image',[send({image:media,caption:'Edited caption',edit:{remoteJid:CH,id:'original-id',server_id:'123',fromMe:true}},{messageId:'edit-id'},[{}])])
await add('pin',[send({pin:{remoteJid:CH,id:'original-id',fromMe:true},type:1,time:86400},{messageId:'pin-id'},[{}])])
await add('edit poll',[send({poll:{name:'Edited poll',values:['A','B']},edit:{remoteJid:CH,id:'original-id',fromMe:true}},{messageId:'edit-id',newsletterSubscriberOnly:true},[{}])])
await add('edit link preview subscriber-only',[send({text:'https://example.test/update',linkPreview:{'canonical-url':'https://example.test/update','matched-text':'https://example.test/update',title:'Edited update'},edit:{remoteJid:CH,id:'original-id',fromMe:true}},{messageId:'edit-id',newsletterSubscriberOnly:true},[{}])])
for(const [type,content] of [['text',{text:'Channel update'}],['media',{image:media}]])
 await add(`delete a ${type} post`,[send(content,{messageId:'original-id'},[{server_id:'123'}]),send({delete:{remoteJid:CH,id:'original-id',fromMe:true}},{messageId:'delete-id'},[{}])])
await add('delete with server id in the key',[send({delete:{remoteJid:CH,id:'original-id',server_id:'123',fromMe:true}},{messageId:'delete-id',newsletterSubscriberOnly:true},[{}])])
await add('mutations need the client id',[send({image:media,edit:{remoteJid:CH,server_id:'123'}}),send({delete:{remoteJid:CH,server_id:'123'}})])
for(const [op,make] of [['edit',k=>({image:media,edit:k})],['revoke',k=>({delete:k})]])
 await add(`${op} key of another channel`,[send(make({id:'original-id',server_id:'123',remoteJid:OTHER})),send(make({id:'original-id',server_id:'123'}),{messageId:'m-id'},[{}])])
await add('delete with empty server id',[send({delete:{remoteJid:CH,id:'original-id',server_id:'',fromMe:true}})])
for(const [op,edit,content] of [['edit','3',{text:'Edited update',edit:{remoteJid:CH,id:'original-id',server_id:'123',fromMe:true}}],['revoke','8',{delete:{remoteJid:CH,id:'original-id',server_id:'123',fromMe:true}}]])
 await add(`rejected ${op}`,[send(content,{messageId:'m-id'},[{error:'403'}]),ack({id:'original-id',error:'403',edit}),ack({id:'original-id',error:'403'})])
await add('mutation timeout',[send({text:'First edit',edit:{remoteJid:CH,id:'post-id'}},{messageId:'m-id'}),send({text:'Second edit',edit:{remoteJid:CH,id:'post-id'}},{messageId:'m-id'}),ack({id:'post-id',error:'403',edit:'3'}),send({text:'Second edit',edit:{remoteJid:CH,id:'post-id'}},{messageId:'m-id'},[{}])])
// reactions
await add('reaction',[send({react:{key:{remoteJid:CH,id:'post-id',server_id:'123',fromMe:false},text:'👍'}},{messageId:'react-id'},[{}])])
await add('reaction removed',[send({react:{key:{remoteJid:CH,id:'post-id',server_id:'123',fromMe:false},text:''}},{messageId:'unreact-id'},[{}])])
await add('reaction from the publish ack',[send({text:'Channel post'},{messageId:'post-id'},[{server_id:'456'}]),send({react:{key:{remoteJid:CH,id:'post-id',fromMe:true},text:'🔥'}},{messageId:'react-id'},[{}])])
await add('reaction without server id',[send({react:{key:{remoteJid:CH,id:'post-id'},text:'👍'}})])
await add('reaction of another channel',[send({react:{key:{remoteJid:OTHER,id:'post-id',server_id:'123'},text:'👍'}})])
await add('rejected reaction',[send({react:{key:{remoteJid:CH,id:'post-id',server_id:'123'},text:'👍'}},{messageId:'react-id'},[{error:'479'}])])
// patch hooks: replacement content, and keeping or dropping the upload handle
const patches={
 poll:Object.assign(()=>({pollCreationMessageV3:{name:'Image poll',pollContentType:proto.Message.PollContentType.IMAGE}}),{fixture:{replace:hex(proto.Message.encode({pollCreationMessageV3:{name:'Image poll',pollContentType:2}}).finish())}}),
 video:Object.assign(()=>({videoMessage:{directPath:'/media/replacement'}}),{fixture:{replace:hex(proto.Message.encode({videoMessage:{directPath:'/media/replacement'}}).finish())}}),
 samePath:Object.assign(m=>({imageMessage:{...m.imageMessage,directPath:'/media/example'}}),{fixture:{imageDirectPath:'/media/example'}}),
 otherPath:Object.assign(m=>({imageMessage:{...m.imageMessage,directPath:'/media/replacement'}}),{fixture:{imageDirectPath:'/media/replacement'}}),
 otherUrl:Object.assign(m=>({imageMessage:{...m.imageMessage,url:'https://mmg.example.test/other'}}),{fixture:{imageUrl:'https://mmg.example.test/other'}}),
 reactB:Object.assign(m=>m.reactionMessage?{...m,reactionMessage:{...m.reactionMessage,key:{remoteJid:CH,id:'post-b',fromMe:true}}}:m,{fixture:{reactionTarget:'post-b'}}),
}
await add('patched poll',[relay({conversation:'Original text'},{messageId:'relay-id',newsletterSubscriberOnly:true})],{patch:patches.poll})
await add('patched media type',[send({image:media},{messageId:'patched-id'},[{}])],{patch:patches.video})
await add('patched same upload path',[send({image:media},{messageId:'patched-id'},[{}])],{patch:patches.samePath})
await add('patched other upload path',[send({image:media},{messageId:'patched-id'},[{}])],{patch:patches.otherPath})
await add('patched other url',[send({image:media},{messageId:'patched-id'},[{}])],{patch:patches.otherUrl})
await add('patched reaction target',[send({text:'Post A'},{messageId:'post-a'},[{server_id:'123'}]),send({text:'Post B'},{messageId:'post-b'},[{server_id:'456'}]),send({react:{key:{remoteJid:CH,id:'post-a',fromMe:true},text:'🔥'}},{messageId:'react-id'},[{}])],{patch:patches.reactB})
// receiving
const pt=m=>({tag:'plaintext',attrs:{},content:Buffer.from(proto.Message.encode(proto.Message.fromObject(m)).finish())})
const R=(attrs,content)=>({tag:'message',attrs:{from:CH,t:'1700000000',...attrs},...(content?{content}:{})})
const receiveStanzas=[
 R({id:'P1',server_id:'101',type:'text'},[pt({conversation:'post'})]),
 R({id:'P2',server_id:'102',type:'media'},[{...pt({imageMessage:{directPath:'/x',caption:'pic'}}),attrs:{mediatype:'image'}}]),
 R({id:'P1',server_id:'101',type:'text',edit:'3'},[pt({extendedTextMessage:{text:'edited'}})]),
 R({id:'P1',server_id:'101',type:'text',edit:'8'},[{tag:'plaintext',attrs:{}}]),
 R({id:'P1',server_id:'101',type:'text',edit:'8'}),
 R({id:'P3',server_id:'103',type:'text'},[pt({protocolMessage:{type:14,key:{remoteJid:CH,fromMe:true,id:'P1'},editedMessage:{conversation:'edited'},timestampMs:1700000000000}})]),
 R({id:'P4',server_id:'104',type:'text'},[pt({protocolMessage:{type:0,key:{remoteJid:CH,fromMe:true,id:'P1'}}})]),
 R({id:'P5',server_id:'105',type:'reaction'},[pt({reactionMessage:{key:{remoteJid:CH,id:'P1'},text:'👍',senderTimestampMs:1700000000000}})]),
 R({id:'P6',server_id:'106',type:'reaction'},[{tag:'reaction',attrs:{code:'👍'}}]),
 R({id:'P7',type:'text',participant:'200@s.whatsapp.net'},[pt({conversation:'from a participant'})]),
]
const repoStub={lidMapping:{getLIDForPN:async()=>null,getPNForLID:async()=>null,storeLIDPNMappings:async()=>{}},migrateSession:async()=>({}),decryptGroupMessage:async()=>{throw new Error('No sender key')},processSenderKeyDistributionMessage:async()=>{}}
const receive=[]
for(const s of receiveStanzas){
 const r=decryptMessageNode(s,'5550001:2@s.whatsapp.net','5550000:2@lid',repoStub,silent,1)
 await r.decrypt()
 const m=r.fullMessage,k=m.key
 receive.push({stanza:node(s),category:r.category??null,author:r.author??null,sender:r.sender??null,key:{remoteJid:k.remoteJid??null,fromMe:k.fromMe??null,id:k.id??null,participant:k.participant??null,server_id:k.server_id??null},stubType:m.messageStubType??null,stubParameters:m.messageStubParameters??null,message:m.message?hex(proto.Message.encode(m.message).finish()):null,timestamp:Number(m.messageTimestamp??0)})
}
const out='tests/fixtures/channels.json'
await writeFile(out,JSON.stringify({source:'Baileys v7.3.1',send:send_cases,receive},null,1)+'\n')
console.log(`wrote ${out}: ${send_cases.length} send cases, ${receive.length} receive cases`)
}finally{await rm(temp,{recursive:true,force:true})}
process.exit(0)
