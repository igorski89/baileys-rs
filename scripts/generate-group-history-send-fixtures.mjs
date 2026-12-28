// The sending half of upstream 7.3.1's Utils/group-history.ts (roadmap track 12),
// run from a built, runnable upstream 7.3.1 checkout (`pnpm install && pnpm build`):
//   shareable: isGroupHistoryShareableMessage;
//   select:    selectGroupHistoryMessages (WAWebRetrieveMessagesForBundle) with a fixed clock;
//   pins:      selectOutOfWindowPinnedMessages;
//   lists:     buildPollAddOptionLists, written with encodeGroupHistory;
//   infos:     toGroupHistoryWebMessageInfo, written with encodeGroupHistory;
//   encode:    encodeGroupHistory of every part, compressGroupHistory's inflated output;
//   tokens:    generateGroupHistoryReportingTokens and buildGroupHistoryReportingNode.
// Each input message is recorded as protococktail's WebMessageInfo wire bytes, with
// the properties Baileys keeps beside it (statusKind, isGroupStatus) and its
// pollAddOption as Message field 121's bytes (encodePollAddOptionMessage), which is
// how baileys-rs holds it. Selections are recorded as indices into the input.
//   node scripts/generate-group-history-send-fixtures.mjs <upstream 7.3.1 checkout>
import {writeFile} from 'node:fs/promises'
import {resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {inflateSync} from 'node:zlib'
const root=resolve(process.argv[2]??'../Baileys'),lib=p=>pathToFileURL(resolve(root,'packages/baileys/lib',p)).href
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const gh=await import(lib('Utils/group-history.js'))
const hex=b=>Buffer.from(b).toString('hex')
const W=proto.WebMessageInfo

const G='120363000000000000@g.us',OTHER='120363999999999999@g.us'
const NOW=1_800_000_000,DAY=86400
const text=(id,t,extra={})=>({key:{remoteJid:G,fromMe:false,id,participant:'111@lid'},message:{conversation:`msg ${id}`},messageTimestamp:t,...extra})
const mine=(id,t,extra={})=>text(id,t,{key:{remoteJid:G,fromMe:true,id},...extra})
const record=m=>{
 const {pollAddOption,statusKind,isGroupStatus,...info}=m
 return {wire:hex(W.encode(W.fromObject(info)).finish()),...(statusKind?{statusKind}:{}),...(isGroupStatus!==undefined?{isGroupStatus}:{}),...(pollAddOption?{pollAddOption:hex(gh.encodePollAddOptionMessage(pollAddOption))}:{})}
}
const index=(inputs,outputs)=>outputs.map(o=>{const i=inputs.indexOf(o);if(i<0)throw Error('not an input');return i})
const image={imageMessage:{mimetype:'image/jpeg'}}
const poll={pollCreationMessage:{name:'q',options:[{optionName:'a'}]}}
const pollAddOption={pollCreationMessageKey:{remoteJid:G,fromMe:true,id:'POLL'},addOption:{optionName:'Friday',optionHash:'abc',optionDatetime:1_800_000_000_000},metadata:{pollNameHash:Buffer.from([1,2,3]),lastEditStanzaId:'E1'}}
const option=(id,parentMessageKey,extra={})=>({key:{remoteJid:G,fromMe:false,id,participant:'777@lid'},messageTimestamp:NOW,message:{messageContextInfo:{messageAssociation:{associationType:20,parentMessageKey}}},pollAddOption,...extra})

// shareable
const shareableInputs=[
 ['text',text('T',NOW)],
 ['empty text',text('E',NOW,{message:{conversation:''}})],
 ['extended text',text('X',NOW,{message:{extendedTextMessage:{text:'x'}}})],
 ['image',text('I',NOW,{message:image})],
 ['audio',text('A',NOW,{message:{audioMessage:{ptt:true}}})],
 ['video note',text('PTV',NOW,{message:{ptvMessage:{}}})],
 ['video',text('V',NOW,{message:{videoMessage:{}}})],
 ['contact',text('C',NOW,{message:{contactMessage:{displayName:'x'}}})],
 ['contacts',text('CA',NOW,{message:{contactsArrayMessage:{}}})],
 ['location',text('L',NOW,{message:{locationMessage:{degreesLatitude:1}}})],
 ['live location',text('LL',NOW,{message:{liveLocationMessage:{}}})],
 ['document',text('D',NOW,{message:{documentMessage:{}}})],
 ['document with caption',text('DC',NOW,{message:{documentWithCaptionMessage:{message:{documentMessage:{}}}}})],
 ['sticker',text('S',NOW,{message:{stickerMessage:{}}})],
 ['sticker with sound',text('SS',NOW,{message:{audioStickerMessage:{message:{stickerMessage:{}}}}})],
 ['sticker pack',text('SP',NOW,{message:{stickerPackMessage:{}}})],
 ['group invite',text('GI',NOW,{message:{groupInviteMessage:{}}})],
 ['poll v1',text('P1',NOW,{message:poll})],
 ['poll v2',text('P2',NOW,{message:{pollCreationMessageV2:{name:'q'}}})],
 ['poll v3',text('P3',NOW,{message:{pollCreationMessageV3:{name:'q'}}})],
 ['poll v5',text('P5',NOW,{message:{pollCreationMessageV5:{name:'q'}}})],
 ['poll v6',text('P6',NOW,{message:{pollCreationMessageV6:{name:'q'}}})],
 ['poll vote',text('PV',NOW,{message:{pollUpdateMessage:{}}})],
 ['event',text('EV',NOW,{message:{eventMessage:{name:'e'}}})],
 ['event answer',text('ER',NOW,{message:{encEventResponseMessage:{}}})],
 ['album',text('AL',NOW,{message:{albumMessage:{}}})],
 ['reaction',text('R',NOW,{message:{reactionMessage:{text:'x'}}})],
 ['protocol',text('PR',NOW,{message:{protocolMessage:{type:0}}})],
 ['no message',{key:{remoteJid:G,id:'N'},messageTimestamp:NOW}],
 ['revoked stub without a message',{key:{remoteJid:G,id:'RV'},messageTimestamp:NOW,messageStubType:1}],
 ['other stub',{key:{remoteJid:G,id:'ST'},messageTimestamp:NOW,messageStubType:2}],
 ['ephemeral text',text('ET',NOW,{message:{ephemeralMessage:{message:{conversation:'x'}}}})],
 ['edited text',text('ED',NOW,{message:{editedMessage:{message:{conversation:'x'}}}})],
 ['view once',text('VO',NOW,{message:{viewOnceMessage:{message:image}}})],
 ['view once v2 in ephemeral',text('VO2',NOW,{message:{ephemeralMessage:{message:{viewOnceMessageV2:{message:image}}}}})],
 ['view once v2 extension',text('VOX',NOW,{message:{viewOnceMessageV2Extension:{message:{audioMessage:{}}}}})],
 ['view once text',text('VOT',NOW,{message:{viewOnceMessage:{message:{conversation:'x'}}}})],
 ['view once flag image',text('VF',NOW,{message:{imageMessage:{viewOnce:true}}})],
 ['view once flag video',text('VFV',NOW,{message:{videoMessage:{viewOnce:true}}})],
 ['view once flag audio',text('VFA',NOW,{message:{audioMessage:{viewOnce:true}}})],
 ['view once flag false',text('VFF',NOW,{message:{imageMessage:{viewOnce:false}}})],
 ['view once in a device sent message',text('DSV',NOW,{message:{deviceSentMessage:{message:{viewOnceMessage:{message:image}}}}})],
 ['view once in an edit',text('EDV',NOW,{message:{editedMessage:{message:{viewOnceMessage:{message:image}}}}})],
 ['view once in a document with caption',text('DCV',NOW,{message:{documentWithCaptionMessage:{message:{viewOnceMessageV2:{message:image}}}}})],
 ['device sent text',text('DS',NOW,{message:{deviceSentMessage:{message:{conversation:'x'}}}})],
 ['group status post',text('GS',NOW,{message:{groupStatusMessageV2:{message:{conversation:'post'}}}})],
 ['group status post v1',text('GS1',NOW,{message:{groupStatusMessage:{message:{conversation:'post'}}}})],
 ['group status add-on',text('GSA',NOW,{isGroupStatus:true})],
 ['isGroupStatus false',text('GSF',NOW,{isGroupStatus:false})],
 ['personal status kind',text('SK',NOW,{statusKind:'personal'})],
 ['group status kind',text('SKG',NOW,{statusKind:'group'})],
 ['revoked group status',{key:{remoteJid:G,id:'RGS'},messageTimestamp:NOW,messageStubType:1,isGroupStatus:true}],
]
const shareable=shareableInputs.map(([label,m])=>({label,message:record(m),expected:gh.isGroupHistoryShareableMessage(m)}))

// select
const select=[]
const sel=(label,messages,options={})=>select.push({label,messages:messages.map(record),options,expected:index(messages,gh.selectGroupHistoryMessages(G,messages,{now:NOW,...options}))})
sel('upstream: last 30 days, newest first',[
 text('old',NOW-31*DAY),text('a',NOW-100),text('b',NOW-50),
 text('other-chat',NOW,{key:{remoteJid:'1@g.us',id:'x',fromMe:false,participant:'1@lid'}}),
 text('reaction',NOW,{message:{reactionMessage:{text:'x'}}}),
 text('failed',NOW,{status:0}),
 text('pending',NOW,{key:{remoteJid:G,id:'pending',fromMe:true},status:1}),
 text('expired',NOW-2*DAY,{ephemeralStartTimestamp:NOW-2*DAY,ephemeralDuration:DAY}),
])
{
 const many=Array.from({length:150},(_,i)=>text(`m${i}`,NOW-i))
 sel('150 messages',many)
 sel('limit 1000',many,{limit:1000})
 sel('limit 10',many,{limit:10})
 sel('limit 0',many,{limit:0})
 sel('limit 100',many,{limit:100})
 sel('limit 99',many,{limit:99})
 sel('limit 101',many,{limit:101})
}
sel('upstream: view once',[text('V1',NOW-100,{message:{viewOnceMessage:{message:image}}}),text('V2',NOW-100,{message:{ephemeralMessage:{message:{viewOnceMessageV2:{message:image}}}}}),text('V3',NOW-100,{message:{imageMessage:{mimetype:'image/jpeg',viewOnce:true}}}),text('IMG',NOW-100,{message:image})])
sel('upstream: group statuses',[text('STATUS',NOW-100,{message:{groupStatusMessageV2:{message:{conversation:'post'}}}}),text('ADDON',NOW-100,{isGroupStatus:true}),text('KEPT',NOW-100)])
sel('upstream: the content timer',[text('expired',NOW-2*DAY,{message:{extendedTextMessage:{text:'x',contextInfo:{expiration:DAY}}}}),text('fresh',NOW-100,{message:{extendedTextMessage:{text:'x',contextInfo:{expiration:DAY}}}})])
sel('the window edges',[text('edge',NOW-30*DAY),text('past edge',NOW-30*DAY-1),text('now',NOW),text('future',NOW+1),text('zero',0),{key:{remoteJid:G,id:'no time',participant:'1@lid'},message:{conversation:'x'}}])
sel('a shorter window',[text('in',NOW-DAY),text('out',NOW-DAY-1)],{timeLimitSeconds:DAY})
sel('a fractional window',[text('in',NOW-10),text('out',NOW-11)],{timeLimitSeconds:10.5})
sel('keys',[
 {key:{remoteJid:G,participant:'1@lid'},message:{conversation:'no id'},messageTimestamp:NOW},
 {key:{remoteJid:G,id:'',participant:'1@lid'},message:{conversation:'empty id'},messageTimestamp:NOW},
 {key:{id:'no chat',participant:'1@lid'},message:{conversation:'x'},messageTimestamp:NOW},
 text('device chat',NOW,{key:{remoteJid:'120363000000000000:3@g.us',id:'device chat',participant:'1@lid'}}),
 text('a user chat',NOW,{key:{remoteJid:'1@s.whatsapp.net',id:'user chat'}}),
])
sel('duplicates',[
 text('D',NOW-1),text('D',NOW-2),
 text('D',NOW-3,{key:{remoteJid:G,fromMe:false,id:'D',participant:'222@lid'}}),
 text('D',NOW-4,{key:{remoteJid:G,fromMe:true,id:'D',participant:'111@lid'}}),
 text('D',NOW-5,{key:{remoteJid:G,fromMe:true,id:'D'}}),
 text('D',NOW-6,{key:{remoteJid:G,fromMe:false,id:'D'},participant:'333@lid'}),
 text('D',NOW-7,{key:{remoteJid:G,fromMe:false,id:'D',participant:''}}),
])
sel('stable order for equal times',[text('first',NOW-5),text('second',NOW-5),text('third',NOW-5),text('newer',NOW-1)])
sel('statuses',[text('error',NOW,{status:0}),text('pending',NOW,{status:1}),text('ack',NOW,{status:2}),text('read',NOW,{status:4}),text('no status',NOW)])
sel('expiry',[
 text('kept',NOW-2*DAY,{ephemeralDuration:DAY,keepInChat:{keepType:1}}),
 text('undone',NOW-2*DAY,{ephemeralDuration:DAY,keepInChat:{keepType:2}}),
 text('start',NOW-DAY,{ephemeralDuration:DAY,ephemeralStartTimestamp:NOW-DAY}),
 text('just alive',NOW-DAY+1,{ephemeralDuration:DAY}),
 text('later start',NOW-2*DAY,{ephemeralDuration:DAY,ephemeralStartTimestamp:NOW-100}),
])
sel('revoked and stubs',[{key:{remoteJid:G,id:'R',participant:'1@lid'},messageTimestamp:NOW,messageStubType:1},{key:{remoteJid:G,id:'S',participant:'1@lid'},messageTimestamp:NOW,messageStubType:20}])

// pins
const pins=[]
const pin=(label,pinned,inWindow,options={})=>pins.push({label,pinned:pinned.map(record),inWindow:inWindow.map(record),options,expected:index(pinned,gh.selectOutOfWindowPinnedMessages(G,pinned,inWindow,{now:NOW,...options}))})
{
 const oldText=text('PIN',NOW-60*DAY),oldImage=text('IMG',NOW-60*DAY,{message:image}),recent=text('RECENT',NOW-DAY)
 pin('upstream: an old text',[oldText],[recent])
 pin('upstream: an old image',[oldImage],[recent])
 pin('upstream: a recent pin',[recent],[recent])
 pin('upstream: only the latest pin',[oldImage,oldText],[])
 pin('two pins, limit 2',[oldImage,oldText],[],{limit:2})
 pin('upstream: same ID, another author',[text('SAME',NOW-60*DAY,{key:{remoteJid:G,fromMe:false,id:'SAME',participant:'2@lid'}})],[text('SAME',NOW-DAY)])
 pin('same ID and author in the window',[text('SAME',NOW-60*DAY)],[text('SAME',NOW-DAY)])
 pin('same ID and author with a device',[text('SAME',NOW-60*DAY,{key:{remoteJid:G,fromMe:false,id:'SAME',participant:'111:4@lid'}})],[text('SAME',NOW-DAY)])
 pin('ours in the window',[mine('MINE',NOW-60*DAY)],[mine('MINE',NOW-DAY)])
 pin('ours and theirs',[mine('MINE',NOW-60*DAY)],[text('MINE',NOW-DAY)])
 pin('ours with and without a participant',[mine('MINE',NOW-60*DAY,{key:{remoteJid:G,fromMe:true,id:'MINE',participant:'999@lid'}})],[mine('MINE',NOW-DAY)])
 pin('theirs without a participant and ours',[text('MINE',NOW-60*DAY,{key:{remoteJid:G,fromMe:false,id:'MINE'}})],[mine('MINE',NOW-DAY)])
 pin('upstream: expired',[text('PIN',NOW-60*DAY,{ephemeralDuration:7*DAY})],[])
 pin('upstream: kept',[text('PIN',NOW-60*DAY,{ephemeralDuration:7*DAY,keepInChat:{keepType:1}})],[])
 pin('upstream: keep undone',[text('PIN',NOW-60*DAY,{ephemeralDuration:7*DAY,keepInChat:{keepType:2}})],[])
 pin('the window edge',[text('EDGE',NOW-30*DAY)],[])
 pin('past the window edge',[text('EDGE',NOW-30*DAY-1)],[])
 pin('another group',[text('PIN',NOW-60*DAY,{key:{remoteJid:OTHER,id:'PIN',participant:'1@lid'}})],[])
 pin('no id',[{key:{remoteJid:G,participant:'1@lid'},message:{conversation:'x'},messageTimestamp:NOW-60*DAY}],[])
 pin('no time',[{key:{remoteJid:G,id:'P',participant:'1@lid'},message:{conversation:'x'}}],[])
 for(const [kind,message] of [['video',{videoMessage:{}}],['audio',{audioMessage:{}}],['video note',{ptvMessage:{}}],['document',{documentMessage:{}}],['sticker',{stickerMessage:{}}],['ephemeral image',{ephemeralMessage:{message:image}}],['location',{locationMessage:{}}],['poll',poll],['reaction',{reactionMessage:{text:'x'}}]])
  pin(`a ${kind}`,[text('PIN',NOW-60*DAY,{message})],[])
 pin('a shorter window',[text('PIN',NOW-2*DAY)],[],{timeLimitSeconds:DAY})
 pin('a revoked pin',[{key:{remoteJid:G,id:'PIN',participant:'1@lid'},messageTimestamp:NOW-60*DAY,messageStubType:1}],[])
 pin('limit 0',[oldText],[],{limit:0})
}

// poll add-option lists, written as a GroupHistory holding only them
const lists=[]
const list=(label,shared,options,now=NOW)=>{
 const out=gh.buildPollAddOptionLists(shared,options,now)
 lists.push({label,shared:shared.map(record),options:options.map(record),now,count:out.length,expected:hex(gh.encodeGroupHistory({messages:[],uncountedAssociatedMessageLists:out}))})
}
{
 const pollMine=mine('POLL',NOW,{message:poll})
 list('upstream: round trip',[pollMine],[option('OPT',{remoteJid:G,fromMe:true,id:'POLL'}),option('ORPHAN',{id:'OTHER'})])
 const pollA=text('POLL',NOW,{key:{remoteJid:G,fromMe:false,id:'POLL',participant:'1@lid'},message:poll})
 const pollB=text('POLL',NOW,{key:{remoteJid:G,fromMe:false,id:'POLL',participant:'2@lid'},message:poll})
 const opt=(id,remoteJid,participant)=>option(id,{remoteJid,fromMe:false,id:'POLL',participant},{key:{remoteJid,fromMe:false,id,participant:'777@lid'}})
 list('upstream: same group, ID and author',[pollA,pollB],[opt('A1',G,'1@lid'),opt('B1',G,'2@lid'),opt('X1','999@g.us','1@lid')])
 list('upstream: author must match',[pollA,text('TEXT',NOW)],[option('OK',{id:'POLL'}),option('WRONG_AUTHOR',{id:'POLL',fromMe:false,participant:'2@lid'}),option('NOT_A_POLL',{id:'TEXT'})])
 list('an ID-only parent with two polls',[pollA,pollB],[option('AMBIGUOUS',{id:'POLL'})])
 list('two options in one list, in order',[pollA],[option('O1',{id:'POLL',participant:'1@lid'}),option('O2',{id:'POLL'}),option('O3',{id:'POLL',participant:'1:3@lid'})])
 list('ours by fromMe',[pollMine,pollA],[option('MINE',{id:'POLL',fromMe:true}),option('THEIRS',{id:'POLL',fromMe:false,participant:'1@lid'})])
 list('upstream: expired',[pollMine],[option('OPT',{id:'POLL'},{messageTimestamp:NOW-2*DAY,ephemeralDuration:DAY})])
 list('upstream: not expired',[pollMine],[option('OPT',{id:'POLL'},{messageTimestamp:NOW-2*DAY})])
 list('without the option',[pollMine],[option('NONE',{id:'POLL'},{pollAddOption:undefined})])
 list('without a parent ID',[pollMine],[option('NOID',{remoteJid:G,fromMe:true})])
 list('without an association',[pollMine],[{...option('NOASSOC',{id:'POLL'}),message:{conversation:'x'}}])
 list('wrapped polls',[mine('V6',NOW,{message:{ephemeralMessage:{message:{pollCreationMessageV6:{name:'q'}}}}}),mine('V5',NOW,{message:{pollCreationMessageV5:{name:'q'}}}),mine('V3',NOW,{message:{pollCreationMessageV3:{name:'q'}}}),mine('V2',NOW,{message:{pollCreationMessageV2:{name:'q'}}})],[option('O6',{id:'V6'}),option('O5',{id:'V5'}),option('O3',{id:'V3'}),option('O2',{id:'V2'})])
 list('ours with a participant in the key',[mine('POLL',NOW,{key:{remoteJid:G,fromMe:true,id:'POLL',participant:'999@lid'},message:poll})],[option('OPT',{id:'POLL',fromMe:true})])
 list('a poll in another chat',[text('POLL',NOW,{key:{remoteJid:OTHER,fromMe:false,id:'POLL',participant:'1@lid'},message:poll})],[option('OPT',{id:'POLL'})])
 list('a poll whose author is the top-level participant',[text('POLL',NOW,{key:{remoteJid:G,fromMe:false,id:'POLL'},participant:'5@lid',message:poll})],[option('OPT',{id:'POLL',participant:'5@lid'})])
 list('an option with its full state',[pollMine],[option('FULL',{id:'POLL'},{reactions:[{key:{id:'r'},text:'x'}],userReceipt:[{userJid:'2@lid'}],status:4,messageSecret:Buffer.alloc(32,3)})])
}

// toGroupHistoryWebMessageInfo
const infos=[]
const info=(label,m)=>infos.push({label,message:record(m),expected:hex(gh.encodeGroupHistory({messages:[gh.toGroupHistoryWebMessageInfo(m)]}))})
info('upstream: drops local state',text('A',NOW,{userReceipt:[{userJid:'2@lid',readTimestamp:NOW}],status:4,starred:true,reactions:[{key:{id:'r'},text:'x'}]}))
info('ours',mine('M',NOW,{participant:'999@lid',status:2}))
info('ours with a participant in the key',mine('MP',NOW,{key:{remoteJid:G,fromMe:true,id:'MP',participant:'999@lid'}}))
info('the author from the top level',text('TOP',NOW,{key:{remoteJid:G,fromMe:false,id:'TOP'},participant:'5@lid'}))
info('the key wins over the top level',text('KEY',NOW,{participant:'5@lid'}))
info('no author',text('NONE',NOW,{key:{remoteJid:G,id:'NONE'}}))
info('every kept field',text('ALL',NOW,{
 ephemeralStartTimestamp:NOW-5,ephemeralDuration:DAY,revokeMessageTimestamp:NOW+1,
 reactions:[{key:{id:'r',remoteJid:G,fromMe:false,participant:'3@lid'},text:'x',senderTimestampMs:5}],
 pollUpdates:[{pollUpdateMessageKey:{id:'v'},vote:{selectedOptions:[Buffer.from([1])]}}],
 pinInChat:{type:1,key:{id:'p'},senderTimestampMs:9},
 eventResponses:[{eventResponseMessageKey:{id:'e'},timestampMs:3}],
 keepInChat:{keepType:1,serverTimestamp:4},
 messageSecret:Buffer.alloc(32,9),
 commentMetadata:{commentParentKey:{id:'A'},replyCount:2},
 starred:true,broadcast:true,pushName:'x',mediaCiphertextSha256:Buffer.from([1]),
 labels:['l'],messageC2STimestamp:5,duration:3,
}))
info('zeros are kept',text('ZERO',NOW,{ephemeralDuration:0,ephemeralStartTimestamp:0,revokeMessageTimestamp:0}))
info('empty lists are dropped',text('EMPTY',NOW,{reactions:[],pollUpdates:[],eventResponses:[]}))
info('a revoke keeps its stub',{key:{remoteJid:G,fromMe:false,id:'R',participant:'1@lid'},messageTimestamp:NOW,messageStubType:1,messageStubParameters:['x']})
info('another stub is dropped',{key:{remoteJid:G,fromMe:false,id:'S',participant:'1@lid'},messageTimestamp:NOW,messageStubType:20})
info('no message, no time',{key:{remoteJid:G,id:'BARE'}})
info('a poll option in its message',{...option('OPT',{id:'POLL'})})

// encode
const encode=[]
const enc=(label,parts)=>{
 const conv=a=>a.map(gh.toGroupHistoryWebMessageInfo)
 const history={messages:conv(parts.messages??[])}
 if(parts.lists)history.uncountedAssociatedMessageLists=parts.lists.map(l=>({messages:l.messages.map(m=>({...gh.toGroupHistoryWebMessageInfo(m),...(m.pollAddOption?{pollAddOption:m.pollAddOption}:{})})),...(l.parent?{parentMessage:l.parent}:{}),...(l.associationType!==undefined?{associationType:l.associationType}:{})}))
 if(parts.comments)history.commentMessages=conv(parts.comments)
 if(parts.pins)history.outOfWindowPinnedMessages=conv(parts.pins)
 if(parts.theme)history.themeMessage=gh.toGroupHistoryWebMessageInfo(parts.theme)
 const encoded=gh.encodeGroupHistory(history)
 const compressed=gh.compressGroupHistory(encoded)
 if(!Buffer.from(inflateSync(compressed)).equals(Buffer.from(encoded)))throw Error('zlib')
 encode.push({label,
  messages:(parts.messages??[]).map(record),
  lists:(parts.lists??[]).map(l=>({messages:l.messages.map(record),parent:l.parent?hex(proto.MessageKey.encode(l.parent).finish()):null,associationType:l.associationType??null})),
  comments:(parts.comments??[]).map(record),pins:(parts.pins??[]).map(record),theme:parts.theme?record(parts.theme):null,
  expected:hex(encoded)})
}
enc('empty',{})
enc('every part',{
 messages:[text('A',NOW),mine('B',NOW-10)],
 lists:[{messages:[option('O1',{id:'A'})],parent:{remoteJid:G,fromMe:false,id:'A',participant:'111@lid'},associationType:20},{messages:[text('C',NOW)],parent:{remoteJid:G,id:'A',fromMe:false},associationType:1},{messages:[]},{messages:[text('Z',NOW)],associationType:0}],
 comments:[text('D',NOW,{commentMetadata:{commentParentKey:{id:'A'}}})],
 pins:[text('E',NOW-90*DAY)],
 theme:mine('F',NOW),
})
enc('a theme without a message',{messages:[text('A',NOW)],theme:{key:{remoteJid:G,fromMe:true,id:'THEME'},messageTimestamp:NOW-900}})
enc('many parts',{messages:Array.from({length:40},(_,i)=>text(`M${i}`,NOW-i)),comments:Array.from({length:3},(_,i)=>text(`C${i}`,NOW)),pins:[text('P',NOW-90*DAY),text('Q',NOW-91*DAY)]})

// reporting tokens
const tokens=[]
const tok=(label,parts,secret,sender)=>{
 const encoded=Buffer.from(encode.find(e=>e.label===parts).expected,'hex')
 const out=gh.generateGroupHistoryReportingTokens(encoded,secret,sender,G)
 const node=gh.buildGroupHistoryReportingNode(out)
 const shape=n=>n?{tag:n.tag,attrs:n.attrs,content:Array.isArray(n.content)?n.content.map(shape):n.content?hex(n.content):null}:null
 tokens.push({label,encoded:parts,secret:hex(secret),sender,group:G,expected:out.map(t=>({stanzaId:t.stanzaId,token:t.reportingToken?hex(t.reportingToken):null,version:t.version??null})),node:shape(node)})
}
enc('upstream: tokens',{messages:[text('A',NOW)],pins:[{key:{remoteJid:G,id:'NOCONTENT',fromMe:true}}]})
enc('tokens in every part',{
 messages:[text('A',NOW),mine('B',NOW,{message:{extendedTextMessage:{text:'hello',contextInfo:{expiration:DAY}}}}),text('I',NOW,{message:{imageMessage:{caption:'c',mediaKey:Buffer.alloc(32,1),fileSha256:Buffer.alloc(32,2)}}}),{key:{remoteJid:G,fromMe:false,id:'',participant:'1@lid'},message:{conversation:'no id'}},{key:{remoteJid:G,id:'REVOKED',participant:'1@lid'},messageStubType:1,messageTimestamp:NOW}],
 lists:[{messages:[option('O1',{id:'A'}),text('L2',NOW,{message:{conversation:'listed'}})],associationType:20}],
 comments:[text('D',NOW,{message:{conversation:'comment'},commentMetadata:{commentParentKey:{id:'A'}}})],
 pins:[text('E',NOW-90*DAY,{message:{extendedTextMessage:{text:'pinned'}}})],
 theme:text('THEME',NOW,{message:{conversation:'not reported'}}),
})
tok('upstream: tokens','upstream: tokens',Buffer.alloc(32,7),'999@lid')
tok('every part','tokens in every part',Buffer.alloc(32,7),'999@lid')
tok('another secret and sender','tokens in every part',Buffer.from(Array.from({length:32},(_,i)=>i)),'12345@lid')
tok('nothing bundled','empty',Buffer.alloc(32,7),'999@lid')

const out={group:G,now:NOW,shareable,select,pins,lists,infos,encode,tokens}
await writeFile('tests/fixtures/group_history_send.json',JSON.stringify(out,null,1)+'\n')
console.log('wrote tests/fixtures/group_history_send.json',Object.fromEntries(Object.entries(out).filter(([,v])=>Array.isArray(v)).map(([k,v])=>[k,v.length])))
