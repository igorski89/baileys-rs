// Sending add-ons and statuses (roadmap track 8), from a built, runnable
// upstream 7.3.1 checkout (`pnpm install && pnpm build`, so
// packages/baileys/lib exists). crypto.randomBytes gives 0x07 bytes and
// Date.now a fixed time, so every run writes the same file.
//   builders: buildPollVoteMessage, buildEventResponseMessage and
//             buildPollAddOptionMessage (IVs and the add-option's new secret
//             are 0x07 bytes), getAddonMetaAttrs and getPollAddOptionMetaNode;
//   status:   isGroupStatusAddon, wrapGroupStatusMessage,
//             generateStatusMentionMessage and getStatusMentionMetaAttrs;
//   content:  generateWAMessageContent for keep, unkeep and an event's
//             reminderOffsetSec, and generateWAMessageFromContent with
//             groupStatus;
//   sends:    makeMessagesRecvSocket's sendMessage with the newsletter socket
//             underneath replaced by a stub, as upstream's
//             __tests__/Socket/status-reaction.test.ts does: a signal
//             repository whose "encryption" is the padded plaintext, device
//             lists in the device cache, stub group metadata, LID mappings and
//             message secrets. Each stanza sent is recorded with its
//             plaintexts (sender-key distributions blanked, as they are random
//             in a real repository), or the error the send threw.
//   node scripts/generate-send-addon-fixtures.mjs <upstream 7.3.1 checkout>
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
crypto.randomBytes=n=>Buffer.alloc(n,7);syncBuiltinESMExports()
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const {buildPollVoteMessage,buildEventResponseMessage,getAddonMetaAttrs}=await import(lib('Utils/message-addon-send.js'))
const {buildPollAddOptionMessage,getPollAddOptionMetaNode}=await import(lib('Utils/group-history.js'))
const {isGroupStatusAddon,wrapGroupStatusMessage,generateStatusMentionMessage,getStatusMentionMetaAttrs}=await import(lib('Utils/group-status.js'))
const {generateWAMessageContent,generateWAMessageFromContent}=await import(lib('Utils/messages.js'))
const {unpadRandomMax16}=await import(lib('Utils/generics.js'))
const hex=b=>Buffer.from(b).toString('hex')
const M=m=>hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
const E=m=>hex(proto.Message.encode(m).finish())
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const err=e=>({ok:false,status:e?.output?.statusCode??null,error:e.message})
const attempt=f=>{try{return {ok:true,...f()}}catch(e){return err(e)}}
const attemptAsync=async f=>{try{return {ok:true,...(await f())}}catch(e){return err(e)}}
const SECRET=Buffer.alloc(32,5)
const G='120363000000000001@g.us',C='800@lid',C2='801@lid',C2_PN='5511999000001@s.whatsapp.net'
const ME='123456789:7@s.whatsapp.net',ME_LID='987654:7@lid'

// ---- builders
const pollKey={remoteJid:G,fromMe:false,id:'POLL1',participant:C2,remoteJidAlt:'x@s.whatsapp.net'}
const jids={originalSender:'801:3@lid',addonSender:ME_LID}
const vote=[
 {key:pollKey,selectedOptions:['A','B']},
 {key:pollKey,selectedOptions:['A','A','B']},
 {key:pollKey,selectedOptions:[]},
 {key:{remoteJid:C,id:'POLL2'},selectedOptions:[Buffer.alloc(32,1),'C',Buffer.alloc(32,1)]},
 {key:{remoteJid:C,id:'POLL3',fromMe:true,participant:''},selectedOptions:['x']},
 {key:pollKey,selectedOptions:['']},
 {key:pollKey,selectedOptions:[Buffer.alloc(31,1)]},
 {key:{remoteJid:C},selectedOptions:['A']},
].map(input=>({input:{key:input.key,selectedOptions:input.selectedOptions.map(o=>typeof o==='string'?o:{hash:hex(o)})},
 result:attempt(()=>({message:E(buildPollVoteMessage(input,SECRET,jids))}))}))
const event=[
 {key:pollKey,response:'going'},
 {key:pollKey,response:'notGoing',extraGuestCount:0},
 {key:{remoteJid:C,id:'EV1',fromMe:true},response:'maybe',extraGuestCount:3},
 {key:pollKey,response:'yes'},
 {key:pollKey,response:'going',extraGuestCount:-1},
 {key:pollKey,response:'going',extraGuestCount:1.5},
 {key:{remoteJid:C},response:'going'},
].map(input=>({input,result:attempt(()=>({message:E(buildEventResponseMessage(input,SECRET,jids))}))}))
const addOption=[
 {key:pollKey,name:'C'},
 {key:{remoteJid:G,id:'POLL4'},name:'Option with ünicode'},
 {key:{remoteJid:G,id:'POLL5',fromMe:true,participant:ME},name:'D'},
 {key:{remoteJid:G},name:'C'},
 {key:pollKey,name:''},
].map(input=>({input,result:attempt(()=>({message:E(buildPollAddOptionMessage(input.key,input.name,SECRET,'801:3@lid',ME_LID))}))}))
const metaMessages=[
 {pollUpdateMessage:{vote:{encPayload:Buffer.from([1]),encIv:Buffer.from([2])}}},
 {pollUpdateMessage:{}},
 {encEventResponseMessage:{encPayload:Buffer.from([1])}},
 {ephemeralMessage:{message:{encEventResponseMessage:{}}}},
 {secretEncryptedMessage:{secretEncType:5}},
 {secretEncryptedMessage:{secretEncType:2}},
 {ephemeralMessage:{message:{secretEncryptedMessage:{secretEncType:5}}}},
 {conversation:'x'},
].map(m=>({message:M(m),addon:getAddonMetaAttrs(proto.Message.fromObject(m))??null,addOption:getPollAddOptionMetaNode(proto.Message.fromObject(m))?.attrs??null}))
// ---- status helpers
const statusCorpus=[
 {conversation:'hi'},
 {conversation:'hi',messageContextInfo:{messageSecret:SECRET}},
 {extendedTextMessage:{text:'t',contextInfo:{stanzaId:'Q'}}},
 {imageMessage:{caption:'c',mimetype:'image/jpeg'}},
 {viewOnceMessage:{message:{imageMessage:{caption:'v'}}}},
 {ephemeralMessage:{message:{extendedTextMessage:{text:'e'}}}},
 {ephemeralMessage:{message:{protocolMessage:{type:0}}}},
 {viewOnceMessage:{message:{reactionMessage:{text:'v'}}}},
 {viewOnceMessageV2:{message:{protocolMessage:{type:0}}}},
 {viewOnceMessageV2Extension:{message:{pollUpdateMessage:{}}}},
 {documentWithCaptionMessage:{message:{keepInChatMessage:{}}}},
 {viewOnceMessageV2:{message:{imageMessage:{caption:'v2'}}}},
 {documentWithCaptionMessage:{message:{documentMessage:{caption:'d'}}}},
 {reactionMessage:{text:'x'}},
 {encReactionMessage:{}},
 {protocolMessage:{type:0}},
 {pollUpdateMessage:{}},
 {keepInChatMessage:{}},
 {pinInChatMessage:{}},
 {encEventResponseMessage:{}},
 {secretEncryptedMessage:{}},
 {groupStatusMessageV2:{message:{conversation:'already'}}},
 {senderKeyDistributionMessage:{groupId:G},conversation:'with skdm'},
 {pollCreationMessageV3:{name:'p'},messageContextInfo:{messageSecret:SECRET}},
 {locationMessage:{degreesLatitude:1}},
 {stickerMessage:{}},
 {audioMessage:{ptt:true}},
]
const status=statusCorpus.map(m=>{const msg=proto.Message.fromObject(m);return {message:M(m),addon:isGroupStatusAddon(msg),wrapped:E(proto.Message.fromObject(wrapGroupStatusMessage(proto.Message.fromObject(m))))}})
const mentionKeys=[{remoteJid:'status@broadcast',fromMe:true,id:'S1'},{remoteJid:'status@broadcast',id:'S2'},{remoteJid:'status@broadcast',fromMe:false,id:'S3',participant:C2},{remoteJid:'status@broadcast',fromMe:true}]
const mentions=[]
for(const key of mentionKeys)for(const target of [C,G,C2_PN])mentions.push({key,target,result:attempt(()=>({message:E(proto.Message.fromObject(generateStatusMentionMessage(key,target))),meta:getStatusMentionMetaAttrs(target)}))})
// ---- content
const contentCases=[
 {keep:{remoteJid:G,fromMe:false,id:'K1',participant:C2}},
 {keep:{remoteJid:C,id:'K2'}},
 {unkeep:{remoteJid:C,fromMe:true,id:'K3',participant:''}},
 {keep:{remoteJid:C,id:'K4'},unkeep:{remoteJid:C,id:'K5'}},
 {keep:null,unkeep:{remoteJid:C,id:'K6'}},
 {keep:{remoteJid:C}},
 {unkeep:{id:'K7'}},
 {event:{name:'E',startDate:NOW+3600000,reminderOffsetSec:900,messageSecret:SECRET}},
 {event:{name:'E',startDate:NOW+3600000,reminderOffsetSec:0,messageSecret:SECRET}},
 {event:{name:'E',startDate:NOW+3600000,reminderOffsetSec:-1,messageSecret:SECRET}},
 {event:{name:'E',startDate:NOW+3600000,reminderOffsetSec:1.5,messageSecret:SECRET}},
 {pollVote:{key:pollKey,selectedOptions:['A']}},
 {eventResponse:{key:pollKey,response:'going'}},
 {addPollOption:{key:pollKey,optionName:'C'}},
]
const toJson=v=>Buffer.isBuffer(v)?{type:'Buffer',data:v.toString('base64')}:Array.isArray(v)?v.map(toJson):v&&typeof v==='object'?Object.fromEntries(Object.entries(v).map(([k,x])=>[k,toJson(x)])):v
const reviveContent=c=>{const r=structuredClone(c);if(r.event){r.event.startDate=new Date(r.event.startDate);r.event.messageSecret=SECRET}return r}
const content=[]
for(const c of contentCases)content.push({content:toJson(c),result:await attemptAsync(async()=>({message:E(await generateWAMessageContent(reviveContent(c),{logger:silent,userJid:ME,getUrlInfo:async()=>undefined}))}))})
const fromContentCases=[
 {jid:G,message:{conversation:'hello'}},
 {jid:G,message:{conversation:'hello',messageContextInfo:{messageSecret:SECRET}}},
 {jid:G,message:{imageMessage:{caption:'c',contextInfo:{stanzaId:'X'}}}},
 {jid:G,message:{viewOnceMessage:{message:{videoMessage:{caption:'v'}}}}},
 {jid:G,message:{reactionMessage:{text:'x',key:{remoteJid:G,id:'GS1'}}}},
 {jid:G,message:{protocolMessage:{type:0,key:{remoteJid:G,id:'GS1'}}}},
 {jid:G,message:{groupStatusMessageV2:{message:{extendedTextMessage:{text:'w'}}}}},
 {jid:G,message:{extendedTextMessage:{text:'quote'}},quoted:true},
 {jid:G,message:{extendedTextMessage:{text:'eph'}},ephemeralExpiration:86400},
 {jid:C,message:{conversation:'no'}},
 {jid:G,message:{conversation:'plain'},groupStatus:false},
]
const quotedMsg={key:{remoteJid:G,fromMe:false,id:'Q1',participant:C2},message:{conversation:'quoted text'}}
const fromContent=fromContentCases.map(c=>({input:{jid:c.jid,message:M(c.message),quoted:!!c.quoted,ephemeralExpiration:c.ephemeralExpiration??null,groupStatus:c.groupStatus??true},
 result:attempt(()=>{const m=generateWAMessageFromContent(c.jid,proto.Message.fromObject(c.message),{userJid:ME,messageId:'GEN1',timestamp:new Date(NOW),groupStatus:c.groupStatus??true,...(c.quoted?{quoted:quotedMsg}:{}),...(c.ephemeralExpiration?{ephemeralExpiration:c.ephemeralExpiration}:{})});return {message:E(m.message),isGroupStatus:m.isGroupStatus===true}})}))

// ---- sends
const temp=await mkdtemp(join(tmpdir(),'baileys-send-addons-'))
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
 const h=globalThis.__send={ends:[],sent:[],groups:world.groups,lids:world.lids,secrets:Object.fromEntries(Object.entries(world.secrets).map(([k,v])=>[k,Buffer.from(v,'hex')]))}
 const sock=makeMessagesRecvSocket({...DEFAULT_CONNECTION_CONFIG,emitOwnEvents:false,logger:silent})
 for(const [user,ids] of Object.entries(world.devices)){const [u,server]=user.split('@');await sock.userDevicesCache.set(user,[...ids.map(device=>({user:u,device,server})),...(world.hosted[user]??[]).map(device=>({user:u,device,server:'hosted.lid'}))])}
 let result
 try{
  if(relay){await sock.relayMessage(jid,proto.Message.fromObject(relay),{messageId:'SEND_'+name,...revive(options)});result={ok:true}}
  else{const out=await sock.sendMessage(jid,reviveSend(content),upstreamOptions({messageId:'SEND_'+name,...options}));result={ok:true,message:out?.message?E(out.message):null,isGroupStatus:out?.isGroupStatus===true}}
 }catch(e){result=err(e)}
 await new Promise(r=>setTimeout(r,20));await tick()
 for(const f of h.ends)f()
 return {name,jid,content,options,...(relay?{relay:M(relay)}:{}),result,stanzas:h.sent.filter(n=>n.tag==='message').map(record)}
}
const key=(remoteJid,id,extra={})=>({remoteJid,id,...extra})
const B=b=>({type:'Buffer',data:b.toString('base64')})
sends=[
 await send('vote_1on1',C,{pollVote:{key:key(C,'POLL1',{fromMe:false}),selectedOptions:['A','B','A']}}),
 await send('vote_group_pn',G,{pollVote:{key:key(G,'POLL2',{fromMe:false,participant:C2_PN}),selectedOptions:[B(Buffer.alloc(32,9))]}}),
 await send('vote_own_alt_chat',C,{pollVote:{key:key(C,'POLLX',{fromMe:true}),selectedOptions:['A'],messageSecret:B(Buffer.alloc(32,6))}}),
 await send('vote_alt_chat_secret',C2,{pollVote:{key:key(C2,'POLLPN',{fromMe:false}),selectedOptions:['B']}}),
 await send('vote_missing_secret',C,{pollVote:{key:key(C,'NOSECRET',{fromMe:false}),selectedOptions:['A']}}),
 await send('vote_wrong_chat',C,{pollVote:{key:key(G,'POLL2',{participant:C2}),selectedOptions:['A']}}),
 await send('vote_short_secret',C,{pollVote:{key:key(C,'POLL1'),selectedOptions:['A'],messageSecret:B(Buffer.alloc(16,1))}}),
 await send('vote_channel','1@newsletter',{pollVote:{key:key('1@newsletter','P'),selectedOptions:['A']}}),
 await send('event_group',G,{eventResponse:{key:key(G,'EV1',{fromMe:false,participant:C2}),response:'going',extraGuestCount:2,messageSecret:B(Buffer.alloc(32,5))}}),
 await send('event_own',C,{eventResponse:{key:key(C,'EV2',{fromMe:true}),response:'maybe'}}),
 await send('event_bad',C,{eventResponse:{key:key(C,'EV2',{fromMe:true}),response:'yes'}}),
 await send('event_no_participant',G,{eventResponse:{key:key(G,'EV1'),response:'going',messageSecret:B(Buffer.alloc(32,5))}}),
 await send('keep_group',G,{keep:key(G,'K1',{fromMe:false,participant:C2})}),
 await send('unkeep_own',C,{unkeep:key(C,'K2',{fromMe:true})}),
 await send('unkeep_other',C,{unkeep:key(C,'K3',{fromMe:false})}),
 await send('keep_no_id',C,{keep:{remoteJid:C}}),
 await send('keep_wrong_chat',C,{keep:key('802@lid','K4')}),
 await send('add_option',G,{addPollOption:{key:key(G,'POLL2',{fromMe:false,participant:C2}),optionName:'C'}}),
 await send('add_option_own',G,{addPollOption:{key:key(G,'POLL5',{fromMe:true}),optionName:'D'}}),
 await send('add_option_no_chat',G,{addPollOption:{key:{id:'POLL2',participant:C2},optionName:'E'}}),
 await send('add_option_1on1',C,{addPollOption:{key:key(C,'POLL1'),optionName:'C'}}),
 await send('add_option_long',G,{addPollOption:{key:key(G,'POLL2',{participant:C2}),optionName:'x'.repeat(256)}}),
 await send('add_option_other_group',G,{addPollOption:{key:key('120363000000000009@g.us','POLL2',{participant:C2}),optionName:'C'}}),
 await send('event_reminder',C,{event:{name:'Party',startDate:NOW+86400000,reminderOffsetSec:3600,messageSecret:B(Buffer.alloc(32,8))}}),
 await send('event_reminder_bad',C,{event:{name:'Party',startDate:NOW+86400000,reminderOffsetSec:-5,messageSecret:B(Buffer.alloc(32,8))}}),
 await send('group_status_text',G,{text:'hello group'},{groupStatus:true}),
 await send('group_status_reaction',G,{react:{text:'❤',key:key(G,'GS1',{fromMe:false,participant:C2})}},{groupStatus:true}),
 await send('group_status_scheduled',G,{text:'later'},{groupStatus:true,scheduledTimestamp:4102444800}),
 await send('group_status_1on1',C,{text:'no'},{groupStatus:true}),
 await send('status_text','status@broadcast',{text:'my status'},{statusJidList:[C,'987654@lid'],backgroundColor:'#ff2200',font:2}),
 await send('status_mentions','status@broadcast',{text:'look'},{statusJidList:[C,'987654@lid'],statusMentions:[C,G,C]}),
 await send('status_relay_image','status@broadcast',null,{statusJidList:[C,'987654@lid']},{imageMessage:{url:'https://mmg.whatsapp.net/m',mimetype:'image/jpeg',caption:'pic',fileSha256:Buffer.alloc(32,1),fileEncSha256:Buffer.alloc(32,2),mediaKey:Buffer.alloc(32,3),fileLength:1234,directPath:'/m',mediaKeyTimestamp:1700000000},messageContextInfo:{messageSecret:Buffer.alloc(32,7)}}),
 await send('group_status_relay_image',G,null,{},{groupStatusMessageV2:{message:{imageMessage:{...{url:'https://mmg.whatsapp.net/m',mimetype:'image/jpeg',caption:'pic',fileSha256:Buffer.alloc(32,1),fileEncSha256:Buffer.alloc(32,2),mediaKey:Buffer.alloc(32,3),fileLength:1234,directPath:'/m',mediaKeyTimestamp:1700000000},contextInfo:{isGroupStatus:true}}}},messageContextInfo:{messageSecret:Buffer.alloc(32,7)}}),
 await send('group_status_relay_video_option',G,null,{groupStatus:true},{videoMessage:{url:'https://mmg.whatsapp.net/v',mimetype:'video/mp4',fileSha256:Buffer.alloc(32,1),fileEncSha256:Buffer.alloc(32,2),mediaKey:Buffer.alloc(32,3),fileLength:99,directPath:'/v'}}),
 await send('status_mentions_many','status@broadcast',{text:'x'},{statusJidList:[C],statusMentions:['1@lid','2@lid','3@lid','4@lid','5@lid','6@lid']}),
 await send('status_mentions_not_status',C,{text:'x'},{statusMentions:[C]}),
 await send('status_mentions_bad_jid','status@broadcast',{text:'x'},{statusJidList:[C],statusMentions:['1@newsletter']}),
 await send('status_reaction_pn','status@broadcast',{react:{text:'🔥',key:key('status@broadcast','ST1',{fromMe:false,participant:C2_PN})}}),
 await send('status_reaction_own','status@broadcast',{react:{text:'👍',key:key('status@broadcast','ST2',{fromMe:true})}}),
 await send('status_reaction_list','status@broadcast',{react:{text:'👍',key:key('status@broadcast','ST3',{fromMe:false})}},{statusJidList:['802@lid']}),
 await send('status_reaction_device','status@broadcast',{react:{text:'😮',key:{id:'ST5',fromMe:false,participant:'801:3@lid'}}}),
 await send('status_reaction_nobody','status@broadcast',{react:{text:'👍',key:key('status@broadcast','ST4',{fromMe:false})}}),
]
sends={world,cases:sends}
}finally{await rm(temp,{recursive:true,force:true})}
const out={secret:hex(SECRET),now:NOW,jids,builders:{vote,event,addOption,meta:metaMessages},status,mentions,content,fromContent,quoted:toJson(quotedMsg),sends}
await writeFile('tests/fixtures/send_addons.json',JSON.stringify(out,(k,v)=>v instanceof Uint8Array?hex(v):v,1)+'\n')
console.log('wrote tests/fixtures/send_addons.json')
