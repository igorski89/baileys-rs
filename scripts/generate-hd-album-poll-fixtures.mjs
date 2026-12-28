// HD photos, albums and image polls (roadmap track 9: upstream 7.1.1 rows
// 12 and 13 as 7.3.1 has them), from a built, runnable upstream 7.3.1
// checkout (`pnpm install && pnpm build`). crypto.randomBytes gives 0x07
// bytes (media keys and message secrets) and Date.now a fixed time, so every
// run writes the same file.
//   helpers: the image poll `optionHash` of generateWAMessageContent,
//            getContentType and normalizeMessageContent over the wrappers;
//   sends:   makeMessagesRecvSocket's sendMessage with the newsletter socket
//            underneath stubbed as in generate-send-addon-fixtures.mjs (track
//            8), plus refreshMediaConn and a mocked fetch for uploads, as
//            upstream's __tests__/Socket/hd-association.test.ts does. Media
//            bytes are no image or video, so neither side makes a thumbnail.
//            Parents are keys this socket never sent, so no send waits for an
//            ACK; the waiting is tested by hand in the Rust test.
//   node scripts/generate-hd-album-poll-fixtures.mjs <upstream 7.3.1 checkout>
import {registerHooks,syncBuiltinESMExports} from 'node:module'
import crypto from 'node:crypto'
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {setImmediate as tick} from 'node:timers/promises'
const root=resolve(process.argv[2]??'../Baileys'),libDir=resolve(root,'packages/baileys/lib')
const lib=p=>pathToFileURL(resolve(libDir,p)).href
const NOW=1700000000000
// `new Date()` too: media keys get their timestamp from it (unixTimestampSeconds).
const RealDate=Date
globalThis.Date=class extends RealDate{constructor(...a){super(...(a.length?a:[NOW]))}static now(){return NOW}}
crypto.randomBytes=n=>Buffer.alloc(n,7);syncBuiltinESMExports()
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const {generateWAMessageContent,getContentType,normalizeMessageContent}=await import(lib('Utils/messages.js'))
const {unpadRandomMax16}=await import(lib('Utils/generics.js'))
const hex=b=>Buffer.from(b).toString('hex')
const M=m=>hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
const E=m=>hex(proto.Message.encode(m).finish())
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const err=e=>({ok:false,status:e?.output?.statusCode??null,error:e.message})
const G='120363000000000001@g.us',C='800@lid',C2='801@lid',C2_PN='5511999000001@s.whatsapp.net',CH='1234567890@newsletter'
const ME='123456789:7@s.whatsapp.net',ME_LID='987654:7@lid'
const UPLOAD={url:'https://mmg.whatsapp.net/test-media',direct_path:'/test-media',handle:'upload-handle'}

// ---- helpers
const hashCases=[['Red',Buffer.alloc(32,1)],['Blue',Buffer.alloc(32,2)],['',Buffer.alloc(32,3)],['Ünïcødé 🎨',Buffer.alloc(32,4)]]
const optionHashes=[]
for(const [name,digest] of hashCases){
 const m=await generateWAMessageContent({poll:{name:'p',values:[name],contentType:'IMAGE',optionImageHashes:[digest]}},{logger:silent,userJid:ME,getUrlInfo:async()=>undefined})
 optionHashes.push({name,digest:hex(digest),optionHash:m.pollCreationMessageV3.options[0].optionHash})
}
const wrapperCases=[
 {pollCreationOptionImageMessage:{message:{imageMessage:{caption:'option',directPath:'/o'}}},messageContextInfo:{messageAssociation:{associationType:7,parentMessageKey:{id:'POLL'}}}},
 {associatedChildMessage:{message:{imageMessage:{caption:'hd'}}},messageContextInfo:{messageAssociation:{associationType:10}}},
 {ephemeralMessage:{message:{pollCreationOptionImageMessage:{message:{imageMessage:{caption:'e'}}}}}},
 {pollCreationOptionImageMessage:{message:{videoMessage:{caption:'v'}}}},
 {pollCreationOptionImageMessage:{}},
]
const wrappers=wrapperCases.map(m=>{const msg=proto.Message.decode(proto.Message.encode(proto.Message.fromObject(m)).finish());const n=normalizeMessageContent(msg);return {message:M(m),contentType:getContentType(msg)??null,normalized:n?E(n):null,normalizedType:getContentType(n)??null}})

// ---- sends
const temp=await mkdtemp(join(tmpdir(),'baileys-hd-albums-polls-'))
let sends=[]
try{
const stub=join(temp,'newsletter-stub.mjs')
await writeFile(stub,`import {EventEmitter} from 'node:events'
export const makeNewsletterSocket=()=>{const h=globalThis.__send;h.ev=new EventEmitter();h.ws=new EventEmitter();return {
 authState:{creds:{me:{id:${JSON.stringify(ME)},lid:${JSON.stringify(ME_LID)}},account:{details:Buffer.from([1]),accountSignatureKey:Buffer.from([2]),accountSignature:Buffer.from([3]),deviceSignature:Buffer.from([4])}},
  keys:{get:async()=>({}),set:async()=>{},transaction:async w=>w()}},
 groupMetadata:async jid=>{const g=h.groups[jid];if(!g)throw new Error('no group '+jid);return g},
 signalRepository:{lidMapping:{getLIDForPN:async pn=>h.lids[pn.replace(/:\\d+@/,'@')]??null,getPNForLID:async lid=>Object.entries(h.lids).find(([,l])=>l===lid.replace(/:\\d+@/,'@'))?.[0]??null,getLIDsForPNs:async()=>[],storeLIDPNMappings:async()=>{}},
  validateSession:async()=>({exists:true}),encryptMessage:async({data})=>({type:'msg',ciphertext:data}),
  encryptGroupMessage:async({data})=>({ciphertext:data,senderKeyDistributionMessage:Buffer.from([9,9])}),hasSenderKey:async()=>true,getSenderKeyDistributionMessage:async()=>Buffer.from([9,9])},
 refreshMediaConn:async()=>({auth:'test-auth',ttl:60,hosts:[{hostname:'upload.example.test',maxContentLengthBytes:1048576}],fetchDate:new Date()}),
 serverProps:{},ev:h.ev,ws:h.ws,registerSocketEndHandler:f=>h.ends.push(f),registerConnectionEndHandler:f=>h.ends.push(f),
 sendNode:async n=>{h.sent.push(n)},query:async()=>({tag:'iq',attrs:{type:'result'}}),
 messageSecretStore:{remember(){},get:async k=>{const s=h.secrets[k.remoteJid+'|'+k.id];return s?{messageSecret:s}:undefined},forget(){}}}}`)
registerHooks({resolve(specifier,context,next){
 if(specifier==='./newsletter.js'&&context.parentURL?.endsWith('/Socket/messages-send.js'))return {url:pathToFileURL(stub).href,shortCircuit:true}
 return next(specifier,context)}})
const {DEFAULT_CONNECTION_CONFIG}=await import(lib('Defaults/index.js'))
const {makeMessagesRecvSocket}=await import(lib('Socket/messages-recv.js'))
// The world every send runs in; the Rust test sets up the same.
const world={
 devices:{'987654@lid':[0,7,2],'800@lid':[0,1],'801@lid':[0,3],'802@lid':[0],[C2_PN]:[0]},
 hosted:{'801@lid':[99]},
 lids:{[C2_PN]:C2},
 groups:{[G]:{id:G,addressingMode:'lid',participants:[{id:C2},{id:'802@lid'},{id:'987654@lid'}]}},
 secrets:{[`${C}|POLL1`]:hex(Buffer.alloc(32,1)),[`${G}|POLL2`]:hex(Buffer.alloc(32,2)),[`${C}|EV2`]:hex(Buffer.alloc(32,3)),[`${G}|POLL5`]:hex(Buffer.alloc(32,4)),[`${C2_PN}|POLLPN`]:hex(Buffer.alloc(32,10))},
}
const revive=v=>Array.isArray(v)?v.map(revive):v&&typeof v==='object'?(v.type==='Buffer'&&typeof v.data==='string'?Buffer.from(v.data,'base64'):Object.fromEntries(Object.entries(v).map(([k,x])=>[k,revive(x)]))):v
const upstreamOptions=o=>{const r={...revive(o)};if(typeof r.timestamp==='number')r.timestamp=new Date(r.timestamp);return r}
const reviveSend=c=>{const r=revive(c);if(r.event)r.event.startDate=new Date(r.event.startDate);return r}
// A stanza as the Rust test compares it: <enc> types other than skmsg and
// device identities differ with a real repository, and so do sender keys.
const plain=b=>{const m=proto.Message.decode(unpadRandomMax16(b));if(m.senderKeyDistributionMessage)m.senderKeyDistributionMessage.axolotlSenderKeyDistributionMessage=Buffer.alloc(0);return E(m)}
const shape=n=>{const out={tag:n.tag,attrs:{...n.attrs}}
 if(n.content instanceof Uint8Array)out.bytes=hex(n.content)
 else if(Array.isArray(n.content))out.content=n.content.map(shape)
 return out}
const record=n=>({tag:n.tag,attrs:n.attrs,content:(n.content??[]).filter(c=>c.tag!=='device-identity').map(c=>{
 if(c.tag==='enc'){const {type,...attrs}=c.attrs;return {tag:'enc',attrs:type==='skmsg'?c.attrs:attrs,plaintext:c.content?plain(c.content):null}}
 if(c.tag==='participants')return {tag:'participants',to:c.content.map(t=>{const e=t.content.find(x=>x.tag==='enc');const {type,...attrs}=e.attrs;return {jid:t.attrs.jid,attrs,plaintext:plain(e.content)}})}
 return shape(c)})})
// `relay` is a prebuilt message for relayMessage (media needs no upload then).
async function send(name,jid,content,options={},relay){
 const h=globalThis.__send={ends:[],sent:[],uploads:[],groups:world.groups,lids:world.lids,secrets:Object.fromEntries(Object.entries(world.secrets).map(([k,v])=>[k,Buffer.from(v,'hex')]))}
 globalThis.Deno={} // the upload goes through fetch, as in generate-channel-fixtures.mjs
 globalThis.fetch=async(url,init)=>{const body=Buffer.from(await new Response(init?.body).arrayBuffer());h.uploads.push({url:String(url).replace(/\?.*/,''),body:hex(body)});return Response.json(UPLOAD)}
 const sock=makeMessagesRecvSocket({...DEFAULT_CONNECTION_CONFIG,emitOwnEvents:false,logger:silent})
 for(const [user,ids] of Object.entries(world.devices)){const [u,server]=user.split('@');await sock.userDevicesCache.set(user,[...ids.map(device=>({user:u,device,server})),...(world.hosted[user]??[]).map(device=>({user:u,device,server:'hosted.lid'}))])}
 let result
 try{
  if(relay){await sock.relayMessage(jid,proto.Message.fromObject(relay),{messageId:'SEND_'+name,...revive(options)});result={ok:true}}
  else{const out=await sock.sendMessage(jid,reviveSend(content),upstreamOptions({messageId:'SEND_'+name,...options}));result={ok:true,message:out?.message?E(out.message):null,isGroupStatus:out?.isGroupStatus===true}}
 }catch(e){result=err(e)}
 await new Promise(r=>setTimeout(r,20));await tick()
 for(const f of h.ends)f()
 return {name,jid,content,options,...(relay?{relay:M(relay)}:{}),result,uploads:h.uploads,stanzas:h.sent.filter(n=>n.tag==='message').map(record)}
}
const key=(remoteJid,id,extra={})=>({remoteJid,id,...extra})
const B=b=>({type:'Buffer',data:b.toString('base64')})
const MEDIA=B(Buffer.from('standard media'))
const own=(chat,id)=>key(chat,id,{fromMe:true})
const hd=chat=>({type:'HD',parent:own(chat,'PARENT')})
const H1=B(Buffer.alloc(32,1)),H2=B(Buffer.alloc(32,2))
sends=[
 await send('hd_image_1on1',C,{image:MEDIA,association:hd(C)}),
 await send('hd_image_group',G,{image:MEDIA,caption:'in HD',association:hd(G)}),
 await send('hd_image_named_type',G,{image:MEDIA,association:{type:'HD_IMAGE_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('hd_image_ephemeral',C,{image:MEDIA,association:hd(C)},{ephemeralExpiration:86400}),
 await send('hd_image_message_parent',G,{image:MEDIA,association:{type:'HD',parent:{key:own(G,'PARENT'),message:{imageMessage:{caption:'standard'}}}}}),
 await send('hd_video_group',G,{video:MEDIA,association:hd(G)}),
 await send('hd_video_1on1',C,{video:MEDIA,caption:'clip',association:hd(C)}),
 await send('hevc_video',G,{video:MEDIA,association:{type:'HEVC_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('av1_video',G,{video:MEDIA,association:{type:'AV1_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('original_image',G,{image:MEDIA,association:{type:'ORIGINAL_IMAGE_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('bot_plugin_text',G,{text:'plugin reply',association:{type:'BOT_PLUGIN',parent:{key:own(G,'PARENT'),message:{conversation:'parent'}}}}),
 await send('bot_plugin_edit',G,{text:'edited reply',edit:own(G,'R1'),association:{type:'BOT_PLUGIN',parent:own(G,'PARENT')}}),
 await send('unknown_type_text',C,{text:'linked',association:{type:'UNKNOWN',parent:key(C,'OTHER',{fromMe:false})}}),
 await send('status_reaction_type_text',C,{text:'x',association:{type:'STATUS_REACTION',parent:own(C,'S1')}}),
 await send('media_poll_child',G,{image:MEDIA,caption:'Red',association:{type:'MEDIA_POLL',parent:own(G,'POLL')}}),
 await send('media_poll_child_1on1',C,{image:MEDIA,caption:'Blue',association:{type:'MEDIA_POLL',parent:own(C,'POLL')}}),
 await send('media_poll_child_bare_parent',G,{image:MEDIA,caption:'Red',association:{type:'MEDIA_POLL',parent:{id:'POLL'}}}),
 await send('media_poll_child_edit',G,{image:MEDIA,caption:'Green',edit:own(G,'OPT1'),association:{type:'MEDIA_POLL',parent:own(G,'POLL')}}),
 await send('album_parent_group',G,{album:{expectedImageCount:2,expectedVideoCount:0}}),
 await send('album_parent_1on1',C,{album:{expectedImageCount:3}}),
 await send('album_child_association',G,{image:MEDIA,association:{type:'MEDIA_ALBUM',parent:own(G,'ALBUM')}}),
 await send('album_child_legacy',G,{image:MEDIA,albumParentKey:own(G,'ALBUM')}),
 await send('album_child_video',C,{video:MEDIA,caption:'v',association:{type:'MEDIA_ALBUM',parent:own(C,'ALBUM')}}),
 await send('album_child_edit',G,{image:MEDIA,caption:'e',edit:own(G,'IMG1'),association:{type:'MEDIA_ALBUM',parent:own(G,'ALBUM')}}),
 await send('poll_image',G,{poll:{name:'Color?',values:['Red','Blue'],contentType:'IMAGE',optionImageHashes:[H1,H2]}}),
 await send('poll_image_1on1_multi',C,{poll:{name:'Pick',values:['Red','Blue'],selectableCount:0,contentType:'IMAGE',optionImageHashes:[H1,H2]}}),
 await send('poll_image_announcement',G,{poll:{name:'A',values:['Red','Blue'],contentType:'IMAGE',optionImageHashes:[H1,H2],toAnnouncementGroup:true}}),
 await send('poll_text_explicit',G,{poll:{name:'T',values:['a','b'],selectableCount:2,contentType:'TEXT'}}),
 await send('poll_text_single',C,{poll:{name:'T',values:['a','b'],selectableCount:1,contentType:'TEXT'}}),
 await send('poll_unknown_type',G,{poll:{name:'U',values:['a','b'],contentType:'UNKNOWN'}}),
 await send('poll_lowercase_type',G,{poll:{name:'L',values:['a','b'],contentType:'image'}}),
 await send('poll_image_no_hashes',G,{poll:{name:'X',values:['a'],contentType:'IMAGE'}}),
 await send('poll_image_empty_hashes',G,{poll:{name:'X',values:['a'],contentType:'IMAGE',optionImageHashes:[]}}),
 await send('poll_hashes_without_image',G,{poll:{name:'X',values:['a'],optionImageHashes:[H1]}}),
 await send('poll_hashes_text',G,{poll:{name:'X',values:['a'],contentType:'TEXT',optionImageHashes:[H1]}}),
 await send('poll_image_short_hash',G,{poll:{name:'X',values:['a','b'],contentType:'IMAGE',optionImageHashes:[H1,B(Buffer.alloc(31,2))]}}),
 await send('poll_image_count_mismatch',G,{poll:{name:'X',values:['a','b'],contentType:'IMAGE',optionImageHashes:[H1]}}),
 await send('reject_hd_text',G,{text:'t',association:hd(G)}),
 await send('reject_hd_image_type_on_video',G,{video:MEDIA,association:{type:'HD_IMAGE_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_original_image_on_video',G,{video:MEDIA,association:{type:'ORIGINAL_IMAGE_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_hd_video_type_on_image',G,{image:MEDIA,association:{type:'HD_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_streamed_hevc_on_image',G,{image:MEDIA,association:{type:'STREAMED_HEVC_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_media_poll_text',G,{text:'Red',association:{type:'MEDIA_POLL',parent:{id:'poll'}}}),
 await send('reject_media_poll_video',G,{video:MEDIA,association:{type:'MEDIA_POLL',parent:{id:'poll'}}}),
 await send('reject_unknown_type',G,{image:MEDIA,association:{type:'FOO',parent:own(G,'PARENT')}}),
 await send('reject_unknown_video_suffix',G,{image:MEDIA,association:{type:'FOO_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_unknown_video_suffix_on_video',G,{video:MEDIA,association:{type:'FOO_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_both_options',G,{image:MEDIA,albumParentKey:own(G,'ALBUM'),association:{type:'MEDIA_ALBUM',parent:own(G,'ALBUM')}}),
 await send('reject_hd_view_once',G,{image:MEDIA,viewOnce:true,association:hd(G)}),
 await send('reject_hd_ptv',G,{video:MEDIA,ptv:true,association:hd(G)}),
 await send('reject_hd_gif',G,{video:MEDIA,gifPlayback:true,association:hd(G)}),
 await send('reject_hevc_edit',G,{video:MEDIA,edit:own(G,'V1'),association:{type:'HEVC_VIDEO_DUAL_UPLOAD',parent:own(G,'PARENT')}}),
 await send('reject_hd_edit',G,{image:MEDIA,edit:own(G,'I1'),association:hd(G)}),
 await send('reject_hd_status','status@broadcast',{image:MEDIA,association:hd('status@broadcast')},{statusJidList:[C]}),
 await send('reject_hd_broadcast_list','12345@broadcast',{image:MEDIA,association:hd('12345@broadcast')}),
 await send('reject_association_scheduled',G,{image:MEDIA,association:{type:'MEDIA_ALBUM',parent:own(G,'ALBUM')}},{scheduledTimestamp:4102444800}),
 await send('reject_album_parent_key_scheduled',G,{image:MEDIA,albumParentKey:own(G,'ALBUM')},{scheduledTimestamp:4102444800}),
 await send('channel_hd_image',CH,{image:MEDIA,association:hd(CH)}),
 await send('channel_hd_video',CH,{video:MEDIA,association:hd(CH)}),
 await send('channel_media_poll_child',CH,{image:MEDIA,caption:'Red',association:{type:'MEDIA_POLL',parent:own(CH,'POLL')}}),
 await send('channel_album_child',CH,{image:MEDIA,association:{type:'MEDIA_ALBUM',parent:own(CH,'ALBUM')}}),
 await send('channel_image_poll',CH,{poll:{name:'Color?',values:['Red','Blue'],contentType:'IMAGE',optionImageHashes:[H1,H2]}}),
]
sends={world,cases:sends}
}finally{await rm(temp,{recursive:true,force:true})}
const out={now:NOW,upload:UPLOAD,optionHashes,wrappers,sends}
await writeFile('tests/fixtures/hd_albums_polls.json',JSON.stringify(out,(k,v)=>v instanceof Uint8Array?hex(v):v,1)+'\n')
console.log('wrote tests/fixtures/hd_albums_polls.json')
