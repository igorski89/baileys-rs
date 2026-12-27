// Original MIT 7.3.1 group history receive helpers (Utils/group-history.ts, copied into
// the tree by scripts/oracle-tree.sh as group-history-731.ts, with 7.3.1's proto-wire.ts,
// jid-utils.ts as jid-utils-731.ts and messages.ts as messages-731.ts) over a corpus:
//   decode:     decompressGroupHistory + decodeGroupHistory of bundles that
//               encodeGroupHistory + compressGroupHistory made, and of hand-made bytes
//               (unknown fields, wrong wire types, the record cap, the inflate cap);
//   receivers:  isGroupHistoryReceiver, with 5c3310b1 (GHSA-jh5r-fcvq-7393);
//   validation: validateMessageHistoryBundle;
//   process:    processGroupHistoryBundle with a fixed clock.
// The tree's schema is ours, where MessageHistoryMetadata field 2 keeps its old name
// (oldestMessageTimestamp; protococktail: oldestMessageTimestampInWindow) and Message
// field 121 (pollAddOptionMessage) is declared; protococktail has no field 121, so
// upstream keeps a bundled add-option only as the non-schema `pollAddOption` property,
// which protobufjs' encode and toJSON leave out. Each processed message is recorded
// as its wire bytes without field 121, plus that `pollAddOption` (translated keys), so
// the fixture pins upstream's translated key and not the untranslated copy our schema
// decodes. Inputs are recorded as bytes before processing, which mutates them.
//   node scripts/generate-group-history-fixtures.mjs <oracle tree>
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
import {deflateSync} from 'node:zlib'
const upstream=resolve(process.argv[2]??'../Baileys'),require=createRequire(resolve('.cache/fixture-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-group-history-'))
const cut=(text,from,to)=>{const a=text.indexOf(from),b=text.indexOf(to,a+from.length);if(a<0||b<0)throw Error(`slice ${from}..${to} not found`);return text.slice(a,b)}
const swap=(text,from,to)=>{if(text.split(from).length!==2)throw Error(`expected one ${JSON.stringify(from)}`);return text.replace(from,()=>to)}
const boom=JSON.stringify(pathToFileURL(require.resolve('@hapi/boom')).href)
const hex=b=>Buffer.from(b).toString('hex')
try {
 const protoSource=(await readFile(join(upstream,'WAProto/index.js'),'utf8')).replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href));await writeFile(join(temp,'proto.mjs'),protoSource)
 let jid=await readFile(join(upstream,'src/WABinary/jid-utils-731.ts'),'utf8');jid=jid.replace(/export enum WAJIDDomains \{([^}]+)\}/,(_,body)=>'export const WAJIDDomains = {'+body.replaceAll('=',':')+'}');await writeFile(join(temp,'jid.mjs'),stripTypeScriptTypes(jid))
 const g=await readFile(join(upstream,'src/Utils/generics.ts'),'utf8');await writeFile(join(temp,'generics.mjs'),stripTypeScriptTypes(cut(g,'export const toNumber','export type DebouncedTimeout')))
 const m=await readFile(join(upstream,'src/Utils/messages-731.ts'),'utf8');await writeFile(join(temp,'messages.mjs'),stripTypeScriptTypes(cut(m,'export const getContentType','/**\n * Extract the true message content')))
 let wire=await readFile(join(upstream,'src/Utils/proto-wire.ts'),'utf8');wire=swap(wire,"from '@hapi/boom'",`from ${boom}`);await writeFile(join(temp,'proto-wire.mjs'),stripTypeScriptTypes(wire))
 const store=await readFile(join(upstream,'src/Utils/message-secret-store.ts'),'utf8')
 let src=await readFile(join(upstream,'src/Utils/group-history-731.ts'),'utf8')
 // Only the receive side runs; the send side's imports are stubbed.
 const body=cut(src,'/** mimetype of the encrypted bundle','/** version of the reporting tokens')
 src=`import { Boom } from ${boom}
import { createHash } from 'crypto'
import { proto } from './proto.mjs'
import { deflateSync, inflateSync } from 'zlib'
import { areJidsSameUser, isHostedLidUser, isHostedPnUser, isJidGroup, isLidUser, isPnUser, jidDecode, jidNormalizedUser } from './jid.mjs'
import { toNumber } from './generics.mjs'
import { normalizeMessageContent, getContentType } from './messages.mjs'
import { bytesField, readFields, stringField, varintField } from './proto-wire.mjs'
const messageAssociationTypes = {}, SECRET_ENC_TYPE = {}, messageSecretCrypto = {}
const isGroupStatusMessage = () => { throw Error('send side') }
const downloadContentFromMessage = () => { throw Error('not run') }
${cut(store,'export const getEphemeralExpiration','/**\n * When WhatsApp Web would delete')}
${body}`
 // Our schema's name for MessageHistoryMetadata field 2 (898a0abc renamed it upstream).
 src=src.replaceAll('oldestMessageTimestampInWindow','oldestMessageTimestamp')
 await writeFile(join(temp,'group-history.mjs'),stripTypeScriptTypes(src))
 const {proto}=await import(pathToFileURL(join(temp,'proto.mjs')))
 const gh=await import(pathToFileURL(join(temp,'group-history.mjs')))
 const W=proto.WebMessageInfo
 const failure=e=>({status:e.output?.statusCode??null,message:e.message})
 // zlib's and protobufjs' own errors are not Booms: recorded with a null status
 const run=f=>{try{return {ok:f()}}catch(e){if(!e.isBoom&&!e.code&&!(e instanceof RangeError))throw e;return {error:failure(e)}}}
 // A record as upstream holds it: its bytes without field 121, and the add-option it read.
 const record=msg=>{
  const copy=W.decode(W.encode(msg).finish())
  if(copy.message)copy.message.pollAddOptionMessage=null
  const out={wire:hex(W.encode(copy).finish())}
  if(msg.pollAddOption)out.pollAddOption=hex(proto.Message.PollAddOptionMessage.encode(msg.pollAddOption).finish())
  return out
 }
 const historyJson=h=>({
  messages:h.messages.map(record),
  lists:(h.uncountedAssociatedMessageLists||[]).map(l=>({messages:l.messages.map(record),parent:l.parentMessage?hex(proto.MessageKey.encode(l.parentMessage).finish()):null,associationType:l.associationType??null})),
  comments:(h.commentMessages||[]).map(record),
  pins:(h.outOfWindowPinnedMessages||[]).map(record),
  theme:h.themeMessage?record(h.themeMessage):null,
 })

 const G='120363000000000001@g.us',ME='15550001111:7@s.whatsapp.net',ME_LID='987654321:7@lid',S='15550002222@s.whatsapp.net',P='15550003333@s.whatsapp.net',PL='55555@lid'
 const NOW=1_800_000_000,DAY=86400
 const key=(id,extra={})=>({remoteJid:G,id,...extra})
 const text=(id,t,extra={})=>({key:key(id,extra.key||{}),message:extra.message||{conversation:`text ${id}`},messageTimestamp:t,...(({key,message,...r})=>r)(extra)})
 const addOption=(pollKey,name)=>({pollCreationMessageKey:pollKey,addOption:{optionName:name,optionHash:`hash-${name}`},metadata:{pollNameHash:Buffer.from('ab','hex')}})

 // decode
 const decode=[]
 const encoded=(label,history,extra={})=>{
  const bytes=gh.compressGroupHistory(gh.encodeGroupHistory(history))
  // the large ones only by size
  const summary=h=>({messages:h.messages.length,lists:(h.uncountedAssociatedMessageLists||[]).map(l=>l.messages.length)})
  const r=run(()=>(extra.summary?summary:historyJson)(gh.decodeGroupHistory(gh.decompressGroupHistory(bytes,extra.max))))
  decode.push({label,bytes:hex(bytes),max:extra.max??null,...(r.error?{error:r.error}:{[extra.summary?'summary':'history']:r.ok})})
 }
 const raw=(label,plain,extra={})=>{
  const bytes=extra.zlib??deflateSync(plain)
  const r=run(()=>historyJson(gh.decodeGroupHistory(gh.decompressGroupHistory(bytes,extra.max))))
  decode.push({label,bytes:hex(bytes),max:extra.max??null,...(r.error?{error:r.error}:{history:r.ok})})
 }
 encoded('empty',{messages:[]})
 encoded('every part',{
  messages:[text('A',NOW-100,{key:{participant:P}}),text('B',NOW-50,{key:{fromMe:true}})],
  uncountedAssociatedMessageLists:[
   {messages:[{...text('O1',NOW-40,{key:{participant:P}}),pollAddOption:addOption({id:'POLL'},'one')},text('O2',NOW-39,{key:{participant:P}})],parentMessage:key('POLL',{participant:P}),associationType:20},
   {messages:[text('X',NOW-30,{key:{participant:P}})],associationType:1},
   {messages:[]},
  ],
  commentMessages:[text('C',NOW-20,{key:{participant:P},commentMetadata:{commentParentKey:{id:'A'},replyCount:1}})],
  outOfWindowPinnedMessages:[text('PIN',NOW-90*DAY,{key:{participant:P}})],
  themeMessage:text('THEME',NOW-200*DAY,{key:{participant:P}}),
 })
 {
  const many=n=>({messages:Array.from({length:n},(_,i)=>({key:key(`M${i}`,{participant:P}),messageTimestamp:NOW}))})
  encoded('5000 records',many(5000),{summary:true})
  encoded('5001 records',many(5001),{summary:true})
  const lists=n=>({messages:[],uncountedAssociatedMessageLists:[{messages:Array.from({length:n},(_,i)=>({key:key(`L${i}`,{participant:P})})),associationType:20}]})
  encoded('a list and 4999 entries',lists(4999),{summary:true})
  encoded('a list and 5000 entries',lists(5000),{summary:true})
  encoded('5000 messages and a theme',{...many(5000),themeMessage:{key:key('T',{participant:P})}},{summary:true})
  encoded('inflate cap',many(3),{max:16})
 }
 {
  const {bytesField,varintField}=await import(pathToFileURL(join(temp,'proto-wire.mjs')))
  const msg=W.encode(text('U',NOW,{key:{participant:P}})).finish()
  raw('unknown fields and wire types',Buffer.concat([varintField(1,7),bytesField(6,Buffer.from('zz')),bytesField(1,msg),bytesField(2,Buffer.concat([varintField(1,3),bytesField(4,Buffer.from('q')),varintField(3,20),bytesField(1,msg)])),varintField(5,1)]))
  raw('a list association type as bytes is ignored',bytesField(2,Buffer.concat([bytesField(3,Buffer.from('x')),bytesField(1,msg)])))
  raw('the last theme wins',Buffer.concat([bytesField(5,msg),bytesField(5,W.encode(text('T2',NOW,{key:{participant:P}})).finish())]))
  // field 121 inside the message of a bundled WebMessageInfo
  const poll=proto.Message.PollAddOptionMessage.encode(addOption({id:'POLL',participant:P},'two')).finish()
  const inner=Buffer.concat([proto.Message.encode({conversation:'x'}).finish(),bytesField(121,poll)])
  raw('an add-option inside a message',bytesField(1,Buffer.concat([W.encode({key:key('Q',{participant:P}),messageTimestamp:NOW}).finish(),bytesField(2,inner)])))
  raw('a truncated field',Buffer.from([0x0a,0x05,0x01]))
  raw('a truncated varint',Buffer.from([0x08,0x80]))
  raw('a group wire type',Buffer.from([0x0b]))
  raw('an overlong varint',Buffer.from([0x08,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0x02]))
  raw('a 64-bit varint',Buffer.concat([Buffer.from([0x08,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0xff,0x01]),bytesField(1,msg)]))
  raw('field 0',Buffer.from([0x02,0x00]))
  raw('fixed-width fields are skipped',Buffer.concat([Buffer.from([0x09,1,2,3,4,5,6,7,8,0x0d,1,2,3,4]),bytesField(1,msg)]))
  raw('a message that does not decode',bytesField(1,Buffer.from([0x0a,0x05])))
  raw('not zlib',null,{zlib:Buffer.from('not zlib at all')})
  raw('truncated zlib',null,{zlib:deflateSync(msg).subarray(0,6)})
 }

 // receivers
 const receivers=[]
 const recv=(label,meta,me)=>receivers.push({label,metadata:meta?hex(proto.Message.MessageHistoryMetadata.encode(meta).finish()):null,me,expected:gh.isGroupHistoryReceiver(meta,me)})
 const both=[ME,ME_LID]
 recv('my number',{historyReceivers:['15550001111@s.whatsapp.net']},both)
 recv('my number with a device',{historyReceivers:['15550001111:3@s.whatsapp.net']},both)
 recv('my LID',{historyReceivers:[S,'987654321@lid']},both)
 recv('my LID digits as a number (GHSA-jh5r)',{historyReceivers:['987654321@s.whatsapp.net']},both)
 recv('my number digits as a LID (GHSA-jh5r)',{historyReceivers:['15550001111@lid']},both)
 recv('my number as c.us',{historyReceivers:['15550001111@c.us']},both)
 recv('my number as hosted',{historyReceivers:['15550001111@hosted']},both)
 recv('my LID as hosted.lid',{historyReceivers:['987654321@hosted.lid']},both)
 recv('a group with my digits',{historyReceivers:['15550001111@g.us']},both)
 recv('someone else',{historyReceivers:[S,P]},both)
 recv('no receivers',{historyReceivers:[]},both)
 recv('no metadata',null,both)
 recv('no LID of mine',{historyReceivers:['987654321@lid']},[ME,null])
 recv('LID only',{historyReceivers:['987654321@lid']},[null,ME_LID])
 recv('a receiver that is no JID and an empty LID of mine',{historyReceivers:['garbage']},[ME,''])

 // validation
 const validation=[]
 const sha=Buffer.alloc(32,1),mk=Buffer.alloc(32,2),enc=Buffer.alloc(32,3)
 const base={mimetype:'application/protobuf',fileSha256:sha,mediaKey:mk,fileEncSha256:enc,directPath:'/v/t62/x',messageHistoryMetadata:{historyReceivers:[ME],oldestMessageTimestamp:NOW-10,messageCount:2}}
 const valid=(label,bundle)=>{const r=run(()=>gh.validateMessageHistoryBundle(bundle));validation.push({label,bundle:hex(proto.Message.MessageHistoryBundle.encode(bundle).finish()),...(r.error?{error:r.error}:{})})}
 const meta=extra=>({...base,messageHistoryMetadata:{...base.messageHistoryMetadata,...extra}})
 valid('valid',base)
 valid('other mimetype',{...base,mimetype:'application/zlib'})
 valid('no mimetype',{...base,mimetype:undefined})
 valid('short fileSha256',{...base,fileSha256:Buffer.alloc(31)})
 valid('no mediaKey',{...base,mediaKey:undefined})
 valid('long fileEncSha256',{...base,fileEncSha256:Buffer.alloc(33)})
 valid('no metadata',{...base,messageHistoryMetadata:undefined})
 valid('no receivers',meta({historyReceivers:[]}))
 valid('no oldest timestamp',meta({oldestMessageTimestamp:undefined}))
 valid('oldest timestamp 0',meta({oldestMessageTimestamp:0}))
 valid('message count 0',meta({messageCount:0}))
 valid('negative message count',meta({messageCount:-1}))
 valid('no message count',meta({messageCount:undefined}))

 // process
 const processCases=[]
 const proc=(label,bundle,history,opts={})=>{
  const bytes=gh.encodeGroupHistory(history)
  // decoded fresh, as a download would give it
  const decoded=gh.decodeGroupHistory(bytes)
  const me=opts.me??ME,meLid=opts.meLid===undefined?ME_LID:opts.meLid,now=opts.now??NOW
  const r=run(()=>gh.processGroupHistoryBundle(bundle,decoded,{meId:me,meLid:meLid??undefined,now}))
  processCases.push({label,bundle:{key:hex(proto.MessageKey.encode(bundle.key).finish()),participant:bundle.participant??null},history:hex(bytes),me,meLid:meLid??null,now,...(r.error?{error:r.error}:{messages:r.ok.map(record)})})
 }
 const bundle={key:{remoteJid:G,fromMe:false,id:'BUNDLE',participant:S}}
 proc('authors and filters',bundle,{messages:[
  text('SENDER',NOW-10,{key:{fromMe:true}}),
  text('OTHER',NOW-20,{key:{participant:P}}),
  text('ME_PN',NOW-30,{key:{participant:'15550001111@s.whatsapp.net'}}),
  text('ME_LID',NOW-40,{key:{participant:'987654321@lid'}}),
  text('INFO_PARTICIPANT',NOW-45,{participant:PL}),
  {message:{conversation:'no id'},key:{remoteJid:G,participant:P},messageTimestamp:NOW},
  text('NO_PARTICIPANT',NOW-50),
  text('OLD',NOW-91*DAY,{key:{participant:P}}),
  text('EDGE',NOW-90*DAY,{key:{participant:P}}),
  text('NO_TS',undefined,{key:{participant:P}}),
  text('EXPIRED',NOW-7200,{key:{participant:P},ephemeralDuration:3600,ephemeralStartTimestamp:NOW-7200}),
  text('NOT_EXPIRED',NOW-60,{key:{participant:P},ephemeralDuration:3600}),
  text('CTX_EXPIRED',NOW-7200,{key:{participant:P},message:{extendedTextMessage:{text:'x',contextInfo:{expiration:3600}}}}),
  text('WRAPPED_EXPIRED',NOW-7200,{key:{participant:P},message:{ephemeralMessage:{message:{extendedTextMessage:{text:'x',contextInfo:{expiration:3600}}}}}}),
  text('KEPT',NOW-7200,{key:{participant:P},ephemeralDuration:3600,keepInChat:{keepType:1}}),
  text('UNDONE_KEEP',NOW-7200,{key:{participant:P},ephemeralDuration:3600,keepInChat:{keepType:2}}),
  text('DUP',NOW-70,{key:{participant:P}}),
  text('DUP',NOW-71,{key:{participant:P},message:{conversation:'second copy'}}),
  text('DUP',NOW-72,{key:{participant:PL}}),
  text('TIE_1',NOW-80,{key:{participant:P}}),
  text('TIE_2',NOW-80,{key:{participant:P}}),
 ]})
 proc('a bundle whose sender is in the message info',{key:{remoteJid:G,id:'B2'},participant:S},{messages:[text('A',NOW-1,{key:{fromMe:true}})]})
 proc('from me',{key:{remoteJid:G,id:'B3',fromMe:true,participant:S}},{messages:[text('A',NOW-1,{key:{fromMe:true}})]})
 proc('not a group',{key:{remoteJid:S,id:'B4',participant:S}},{messages:[]})
 proc('no sender',{key:{remoteJid:G,id:'B5'}},{messages:[]})
 proc('without my LID',bundle,{messages:[text('ME_LID',NOW-1,{key:{participant:'987654321@lid'}})]},{meLid:null})
 proc('pins, theme and comments',bundle,{
  messages:[text('A',NOW-100,{key:{participant:P}}),text('TWICE',NOW-99,{key:{participant:P}}),text('TWICE',NOW-98,{key:{participant:PL}}),text('MINE',NOW-97,{key:{fromMe:true}})],
  outOfWindowPinnedMessages:[text('PIN',NOW-400*DAY,{key:{participant:P}}),text('PIN_NO_TS',undefined,{key:{fromMe:true}}),text('PIN_EXPIRED',NOW-400*DAY,{key:{participant:P},ephemeralDuration:60})],
  commentMessages:[
   text('C_UNIQUE',NOW-10,{key:{participant:P},commentMetadata:{commentParentKey:{id:'A'}}}),
   text('C_MINE',NOW-11,{key:{participant:P},commentMetadata:{commentParentKey:{id:'MINE'}}}),
   text('C_AMBIGUOUS',NOW-12,{key:{participant:PL},commentMetadata:{commentParentKey:{id:'TWICE'}}}),
   text('C_UNKNOWN',NOW-13,{key:{fromMe:true},commentMetadata:{commentParentKey:{id:'NOPE'}}}),
   text('C_FROM_ME',NOW-14,{key:{participant:P},commentMetadata:{commentParentKey:{id:'A',fromMe:true}}}),
   text('C_PARTICIPANT',NOW-15,{key:{participant:P},commentMetadata:{commentParentKey:{id:'A',participant:'15550001111@s.whatsapp.net'}}}),
   text('C_NO_ID',NOW-16,{key:{participant:P},commentMetadata:{commentParentKey:{remoteJid:G}}}),
   text('C_OLD',NOW-100*DAY,{key:{participant:P},commentMetadata:{commentParentKey:{id:'A'}}}),
  ],
  themeMessage:text('THEME',undefined,{key:{fromMe:true}}),
 })
 proc('embedded keys',bundle,{messages:[
  text('POLL',NOW-10,{key:{participant:P},message:{pollCreationMessageV3:{name:'q',options:[{optionName:'a'}],selectableOptionsCount:1}},
   pollUpdates:[{pollUpdateMessageKey:{remoteJid:G,id:'V1',fromMe:true}},{pollUpdateMessageKey:{remoteJid:G,id:'V2',participant:'15550001111@s.whatsapp.net'}},{pollUpdateMessageKey:{remoteJid:G,id:'V3'}},{pollUpdateMessageKey:{remoteJid:G,fromMe:true}},{}],
   reactions:[{key:{remoteJid:G,id:'R1',fromMe:true},text:'👍'},{key:{remoteJid:G,id:'R2',participant:P},text:'❤'},{key:{remoteJid:G,id:'R3'},text:'x'}],
   pinInChat:{key:{remoteJid:G,id:'PIN',fromMe:true},type:1},
   eventResponses:[{eventResponseMessageKey:{remoteJid:G,id:'E1',participant:'987654321@lid'}}]}),
  text('VOTE',NOW-11,{key:{participant:'15550001111@s.whatsapp.net'},message:{pollUpdateMessage:{pollCreationMessageKey:{remoteJid:G,id:'POLL',fromMe:true},vote:{encPayload:Buffer.from('01','hex'),encIv:Buffer.from('02','hex')}}}}),
  text('VOTE_NO_AUTHOR',NOW-12,{key:{participant:P},message:{pollUpdateMessage:{pollCreationMessageKey:{remoteJid:G,id:'POLL'}}}}),
  text('RESPONSE',NOW-13,{key:{fromMe:true},message:{encEventResponseMessage:{eventCreationMessageKey:{remoteJid:G,id:'EV',participant:P},encPayload:Buffer.from('03','hex')}}}),
  text('WRAPPED_VOTE',NOW-14,{key:{participant:P},message:{ephemeralMessage:{message:{pollUpdateMessage:{pollCreationMessageKey:{remoteJid:G,id:'POLL',fromMe:true}}}}}}),
  text('CHILD_OF_SENDER',NOW-15,{key:{fromMe:true},message:{imageMessage:{mimetype:'image/jpeg'},messageContextInfo:{messageAssociation:{associationType:1,parentMessageKey:{remoteJid:G,id:'ALBUM'}}}}}),
  text('CHILD_OF_OTHER',NOW-16,{key:{participant:P},message:{imageMessage:{mimetype:'image/jpeg'},messageContextInfo:{messageAssociation:{associationType:1,parentMessageKey:{remoteJid:G,id:'ALBUM',fromMe:true}}}}}),
  text('CHILD_NO_PARENT_ID',NOW-17,{key:{participant:P},message:{imageMessage:{},messageContextInfo:{messageAssociation:{associationType:1,parentMessageKey:{remoteJid:G}}}}}),
 ]})
 proc('poll add-option lists',bundle,{messages:[text('POLL',NOW-10,{key:{participant:P}})],
  uncountedAssociatedMessageLists:[
   {parentMessage:{remoteJid:G,id:'POLL',participant:P},associationType:20,messages:[
    {...text('ADD_PARENT',NOW-5,{key:{participant:PL}}),pollAddOption:addOption({id:'POLL'},'a')},
    {...text('ADD_OTHER_ID',NOW-6,{key:{participant:PL}}),pollAddOption:addOption({id:'ELSEWHERE'},'b')},
    {...text('ADD_FROM_ME',NOW-7,{key:{fromMe:true}}),pollAddOption:addOption({id:'POLL',fromMe:true},'c')},
    {...text('ADD_PARTICIPANT',NOW-8,{key:{participant:PL}}),pollAddOption:addOption({id:'POLL',participant:'15550001111@s.whatsapp.net'},'d')},
    {...text('ADD_NO_KEY',NOW-9,{key:{participant:PL}}),pollAddOption:{addOption:{optionName:'e'}}},
    text('NO_ADD_OPTION',NOW-4,{key:{participant:PL}}),
    {...text('ADD_OLD',NOW-100*DAY,{key:{participant:PL}}),pollAddOption:addOption({id:'POLL'},'f')},
   ]},
   {parentMessage:{remoteJid:G,id:'P2'},associationType:20,messages:[{...text('ADD_PARENT_NO_AUTHOR',NOW-3,{key:{participant:P}}),pollAddOption:addOption({id:'P2'},'g')}]},
   {associationType:20,messages:[{...text('ADD_NO_PARENT',NOW-2,{key:{participant:P}}),pollAddOption:addOption({id:'POLL'},'h')}]},
   {parentMessage:{remoteJid:G,id:'POLL',participant:P},associationType:1,messages:[{...text('ADD_WRONG_TYPE',NOW-1,{key:{participant:P}}),pollAddOption:addOption({id:'POLL'},'i')}]},
  ]})
 proc('a clock near the epoch',bundle,{messages:[
  text('NO_TS',undefined,{key:{participant:P}}),
  text('TS_0',0,{key:{participant:P}}),
  text('EARLY',5,{key:{participant:P}}),
  text('EXPIRES_NOW',1_000_000-100,{key:{participant:P},ephemeralDuration:100}),
  text('EXPIRES_NEXT',1_000_000-99,{key:{participant:P},ephemeralDuration:100}),
  text('STARTED_EARLIER',1_000_000-10,{key:{participant:P},ephemeralDuration:100,ephemeralStartTimestamp:1_000_000-100}),
 ]},{now:1_000_000})
 proc('many messages at the same time keep their order',bundle,{messages:Array.from({length:40},(_,i)=>text(`SAME_${i}`,NOW-(i%3),{key:{participant:i%2?P:PL}}))})
 proc('a revoked message and statuses',bundle,{messages:[
  {key:key('REVOKED',{participant:P}),messageTimestamp:NOW-5,messageStubType:1},
  text('SECRET',NOW-6,{key:{participant:P},message:{conversation:'s',messageContextInfo:{messageSecret:Buffer.alloc(32,9)}}}),
 ]})

 const out={decode,receivers,validation,process:processCases}
 await writeFile('tests/fixtures/group_history.json',JSON.stringify(out,null,1)+'\n')
 console.log(`Generated ${decode.length} decode, ${receivers.length} receiver, ${validation.length} validation and ${processCases.length} process cases`)
}finally{await rm(temp,{recursive:true,force:true})}
