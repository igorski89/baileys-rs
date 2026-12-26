// Original MIT 7.3.1 add-on decryption (message-addon.ts, copied into the tree
// by scripts/oracle-tree.sh as message-addon-731.ts) over a corpus of add-ons
// and Meta AI replies, run twice:
//   baseline: 7.3.1 as released;
//   master:   with the upstream master hunks ported early (2026-12-22, unreleased):
//             merge b3b881e5 (the bot author must be a bot JID, isBotJid as in
//             master's Utils/bot-message.ts; the stored form and the normalised
//             target_sender_jid both become target senders) and 721f439e (the
//             parent is also tried under the chat's other form, target_chat_lid).
// The inputs are what 7.3.1's cleanMessage (process-message-731.ts) makes of
// each received message. Stored parents go through 7.3.1's MessageSecretStore
// over an in-memory key store; app parents through makeAddonParentLookup.
// Ciphertexts come from nodeMessageSecretCrypto (baileys-core stubbed out).
// Every received add-on (not the bot replies) also goes through 7.3.1's
// processMessageAddon (process-message-731.ts), behind processMessage's branch
// order (protocol messages and reactions first), with master's 91aa7e8d hunk
// (2026-12-22: a vote's senderTimestampMs stays unset when the envelope has no
// time), unbuffered and through the event buffer after the envelope's own
// upsert; its events and logs go to tests/fixtures/message_addon_events.json.
//   node scripts/generate-message-addon-fixtures.mjs <oracle tree>
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
import {writeEventBuffer} from './lib/event-buffer.mjs'
const upstream=resolve(process.argv[2]??'../Baileys'),require=createRequire(resolve('.cache/fixture-tools/package.json')),temp=await mkdtemp(join(tmpdir(),'baileys-message-addons-'))
const cut=(text,from,to)=>{const a=text.indexOf(from),b=text.indexOf(to,a+from.length);if(a<0||b<0)throw Error(`slice ${from}..${to} not found`);return text.slice(a,b)}
const swap=(text,from,to)=>{if(text.split(from).length!==2)throw Error(`expected one ${JSON.stringify(from)}`);return text.replace(from,()=>to)}
try {
 let source=(await readFile(join(upstream,'WAProto/index.js'),'utf8')).replace('"protobufjs/minimal.js"',JSON.stringify(pathToFileURL(require.resolve('protobufjs/minimal.js')).href));await writeFile(join(temp,'proto.mjs'),source)
 for(const name of ['constants','jid-utils']) {let source=await readFile(join(upstream,`src/WABinary/${name}.ts`),'utf8');source=source.replace(/export enum WAJIDDomains \{([^}]+)\}/,(_,body)=>'export const WAJIDDomains = {'+body.replaceAll('=',':')+'}');await writeFile(join(temp,`${name}.mjs`),stripTypeScriptTypes(source).replaceAll("'./constants'","'./constants.mjs'"))}
 const g=await readFile(join(upstream,'src/Utils/generics.ts'),'utf8');await writeFile(join(temp,'generics.mjs'),stripTypeScriptTypes(cut(g,'export const toNumber','export type DebouncedTimeout')))
 const m=await readFile(join(upstream,'src/Utils/messages.ts'),'utf8');await writeFile(join(temp,'messages.mjs'),stripTypeScriptTypes(cut(m,'export const getContentType','/**\n * Extract the true message content')))
 const secretCrypto=await readFile(join(upstream,'src/Utils/message-secret-crypto.ts'),'utf8')
 await writeFile(join(temp,'secret-crypto.mjs'),stripTypeScriptTypes(swap(secretCrypto,"import * as bridge from 'baileys-core'",'const bridge = {}')))
 const sc=await import(pathToFileURL(join(temp,'secret-crypto.mjs')));if(sc.wasmMessageSecretCrypto!==undefined||sc.messageSecretCrypto!==sc.nodeMessageSecretCrypto)throw Error('expected nodeMessageSecretCrypto')
 // message-addon.ts, as released and with the master hunks.
 let src=await readFile(join(upstream,'src/Utils/message-addon-731.ts'),'utf8')
 src=swap(src,"from 'protococktail'","from './proto.mjs'");src=swap(src,"from '../WABinary'","from './jid-utils.mjs'");src=swap(src,"from './generics'","from './generics.mjs'");src=swap(src,"from './message-secret-crypto'","from './secret-crypto.mjs'");src=swap(src,"from './messages'","from './messages.mjs'")
 // Strip mode has no parameter properties.
 src=swap(src,'constructor(\n\t\tprivate readonly deps: MessageAddonDeps,\n\t\tknownPairs: [string | null | undefined, string | null | undefined][]\n\t) {\n','constructor(deps, knownPairs) {\n\t\tthis.deps = deps\n')
 src=swap(src,'private readonly alternates = new Map<string, string>()','alternates = new Map()')
 await writeFile(join(temp,'addon-731.mjs'),stripTypeScriptTypes(src))
 let master=src
 // b3b881e5: isBotJid, verbatim from master's Utils/bot-message.ts.
 master="import { isJidBot as __isJidBot } from './jid-utils.mjs'\nconst PN_BOT_USER_REGEXP = /^1313555\\d{4}$|^131655500\\d{2}$/\nconst isBotJid = (jid: string | undefined): boolean => {\n\tif (!jid) return false\n\tif (isJidMetaAI(jid) || __isJidBot(jid)) return true\n\tif (isPnUser(jid)) {\n\t\tconst user = jidDecode(jid)?.user\n\t\treturn !!user && PN_BOT_USER_REGEXP.test(user)\n\t}\n\n\treturn false\n}\n"+master
 master=swap(master,"\tconst kind = 'botMessage'\n\tconst { key } = input\n","\tconst kind = 'botMessage'\n\tconst { key } = input\n\tif (!isBotJid(bot.author)) {\n\t\treturn fail('invalid-envelope', kind)\n\t}\n\n")
 master=swap(master,'targetSender ? [senderForms.stored] : []','targetSender ? [senderForms.stored, jidNormalizedUser(targetSender)] : []')
 // 721f439e, its message-addon.ts half.
 master=swap(master,'\tconst chat = bot.targetChatJid || key.remoteJid\n','\tconst chats = [bot.targetChatLid, bot.targetChatJid].filter(jid => !!jid) as string[]\n\tconst chat = chats[0] || key.remoteJid\n')
 {const bot=master.indexOf('async function decryptBotMessageAddon'),head=master.slice(0,bot),tail=swap(master.slice(bot),'\tconst parent = await lookupParent(targetKey, deps, resolver)\n',"\tlet parent = await lookupParent(targetKey, deps, resolver)\n\tif (!parent?.messageSecret && chats[1]) {\n\t\t// the prompt may be stored under the chat's other form, with no mapping between the two\n\t\tparent = (await lookupParent({ ...targetKey, remoteJid: jidNormalizedUser(chats[1]) }, deps, resolver)) ?? parent\n\t}\n\n");master=head+tail}
 await writeFile(join(temp,'addon-master.mjs'),stripTypeScriptTypes(master))
 // The store (as in generate-message-secret-fixtures.mjs, without master's 6ea7170c: no sync actions here).
 let store=await readFile(join(upstream,'src/Utils/message-secret-store.ts'),'utf8')
 store=swap(store,"from 'lru-cache'",`from ${JSON.stringify(pathToFileURL(require.resolve('lru-cache')).href)}`)
 store=swap(store,"from 'protococktail'","from './proto.mjs'");store=swap(store,"from '../WABinary'","from './jid-utils.mjs'");store=swap(store,"from './generics'","from './generics.mjs'");store=swap(store,"from './message-addon'","from './addon-731.mjs'");store=swap(store,"from './messages'","from './messages.mjs'")
 const ctor=/constructor\(\s*private readonly keys: SignalKeyStore,\s*private readonly getMeId: \(\) => string \| undefined,\s*private readonly logger\?: ILogger,\s*\/\*\*[^*]*\*\/\s*private readonly lidMapping\?: Pick<LIDMappingStore, 'getLIDForPN' \| 'getPNForLID'>\s*\) \{\}/
 if(!ctor.test(store))throw Error('message-secret-store.ts: constructor not found')
 store=store.replace(ctor,'constructor(keys, getMeId, logger, lidMapping) { this.keys = keys; this.getMeId = getMeId; this.logger = logger; this.lidMapping = lidMapping }')
 await writeFile(join(temp,'store.mjs'),stripTypeScriptTypes(store))
 // 7.3.1's cleanMessage.
 const p=await readFile(join(upstream,'src/Utils/process-message-731.ts'),'utf8')
 await writeFile(join(temp,'clean.mjs'),"import {areJidsSameUser,isHostedLidUser,isHostedPnUser,jidDecode,jidEncode,jidNormalizedUser} from './jid-utils.mjs';import {normalizeMessageContent} from './messages.mjs';"+stripTypeScriptTypes(cut(p,'export const cleanMessage','// TODO: target:audit')))
 // 7.3.1's processMessageAddon, with master's 91aa7e8d.
 let pma=cut(p,'/** Decrypt a received addon','/** Publish the tag')
 pma=swap(pma,'senderTimestampMs: toNumber(content?.pollUpdateMessage?.senderTimestampMs)','senderTimestampMs: content?.pollUpdateMessage?.senderTimestampMs\n\t\t\t\t\t\t\t\t\t? toNumber(content.pollUpdateMessage.senderTimestampMs)\n\t\t\t\t\t\t\t\t\t: undefined')
 await writeFile(join(temp,'process-addon.mjs'),"import {decryptMessageAddon,getMessageAddonKind,makeAddonParentLookup} from './addon-master.mjs';import {normalizeMessageContent} from './messages.mjs';import {toNumber} from './generics.mjs';"+stripTypeScriptTypes(pma)+
  // processMessage's branch order: protocol messages and reactions first (the reaction branch verbatim).
  'export const processAddonBranch=(message,ctx)=>{const content=normalizeMessageContent(message.message);if(content?.protocolMessage)return;if(content?.reactionMessage){ctx.ev.emit("messages.reaction",[{reaction:{...content.reactionMessage,key:message.key},key:content.reactionMessage.key}]);return}if(!getMessageAddonKind(content))return;return processMessageAddon(message,ctx)}')
 const {processAddonBranch}=await import(pathToFileURL(join(temp,'process-addon.mjs'))),{makeEventBuffer}=await writeEventBuffer(upstream,temp)
 const A={baseline:await import(pathToFileURL(join(temp,'addon-731.mjs'))),master:await import(pathToFileURL(join(temp,'addon-master.mjs')))}
 const S=await import(pathToFileURL(join(temp,'store.mjs'))),{cleanMessage}=await import(pathToFileURL(join(temp,'clean.mjs'))),{proto}=await import(pathToFileURL(join(temp,'proto.mjs')))
 // The index of the candidate that authenticated, which the result drops.
 let lastIndex=null
 for(const name of ['decryptAddon','decryptBotMessage']){const real=sc.nodeMessageSecretCrypto[name];sc.nodeMessageSecretCrypto[name]=function(...a){const r=real.apply(this,a);lastIndex=r.index;return r}}
 const toNum=v=>v==null?undefined:typeof v==='object'?v.toNumber():v,crypto=sc.nodeMessageSecretCrypto,hex=b=>b==null?null:Buffer.from(b).toString('hex'),secret=n=>Buffer.alloc(32,n),IV=Buffer.alloc(12,9)
 const lidMap={'100@s.whatsapp.net':'1000@lid','200@s.whatsapp.net':'2000@lid','300@s.whatsapp.net':'3000@lid','500@s.whatsapp.net':'5000:2@lid'},pnMap={'1000@lid':'100@s.whatsapp.net','2000@lid':'200@s.whatsapp.net','3000@lid':'300@s.whatsapp.net','5000@lid':'500:4@s.whatsapp.net'}
 const keyJson=k=>k?{remoteJid:k.remoteJid??null,fromMe:k.fromMe??null,id:k.id??null,participant:k.participant??null}:null
 // An app (getMessage) parent matches on the chat, id and fromMe, and the sender unless it is ours.
 const sameKey=(a,b)=>a.remoteJid===b.remoteJid&&a.id===b.id&&!!a.fromMe===!!b.fromMe&&(!!a.fromMe||(a.participant||'')===(b.participant||''))
 const ME={id:'100:7@s.whatsapp.net',lid:'1000:7@lid'},NOLID={id:'100:7@s.whatsapp.net'}
 const TYPES={pollVote:proto.Message.PollVoteMessage,encReaction:proto.Message.ReactionMessage,eventResponse:proto.Message.EventResponseMessage}
 const USE={pollVote:'Poll Vote',encReaction:'Enc Reaction',encComment:'Enc Comment',eventResponse:'Event Response',eventEdit:'Event Edit',messageEdit:'Message Edit',pollEdit:'Poll Edit',pollAddOption:'Poll Add Option'}
 const ENC_TYPE={eventEdit:1,messageEdit:2,pollEdit:4,pollAddOption:5}
 const parentMessage=n=>({conversation:'parent',messageContextInfo:{messageSecret:typeof n==='number'?secret(n):n}})
 const cases=[]
 // One run of one module: the input as cleaned, fresh store and app parents, every lookup.
 async function run(mod,c){
  const lookups=[]
  const keys=new Map(),keyStore={get:async(type,ids)=>Object.fromEntries(ids.filter(id=>keys.has(id)).map(id=>[id,keys.get(id)])),set:async d=>{for(const [id,v] of Object.entries(d['message-secret']??{}))v?keys.set(id,v):keys.delete(id)}}
  const me=c.me,store=new S.MessageSecretStore(keyStore,()=>me.id,undefined,undefined)
  for(const s of c.stored)store.remember(s.key,proto.Message.decode(Buffer.from(s.message,'hex')),s.timestampS??undefined)
  await store.flush()
  const getMessage=async key=>{const found=c.app.find(a=>sameKey(a.key,key));if(found?.message==='throw')throw Error('lookup failed');return found?.message?proto.Message.decode(Buffer.from(found.message,'hex')):undefined}
  const deps={me,
   getStoredParent:async key=>{lookups.push({op:'stored',key:keyJson(key)});return store.get(key)},
   getParent:async key=>{lookups.push({op:'app',key:keyJson(key)});return mod.makeAddonParentLookup(getMessage)(key)},
   lidMapping:{getLIDForPN:async jid=>{lookups.push({op:'lid',jid});return lidMap[jid]??null},getPNForLID:async jid=>{lookups.push({op:'pn',jid});return pnMap[jid]??null}}}
  let input
  if(c.bot)input={key:c.key,bot:{...c.bot,ciphertext:Buffer.from(c.bot.ciphertext,'hex')}}
  else{const msg=proto.WebMessageInfo.decode(Buffer.from(c.message,'hex'));input={key:Object.assign(msg.key,c.alt),message:msg.message,messageTimestamp:msg.messageTimestamp}}
  lastIndex=null
  const r=await mod.decryptMessageAddon(input,deps)
  const type=TYPES[r.kind]??proto.Message
  return {ok:r.ok,kind:r.kind??null,reason:r.reason??null,targetKey:keyJson(r.targetKey),usedJids:r.usedJids??null,index:r.ok?lastIndex:null,plaintext:hex(r.plaintext),message:r.ok?hex(type.encode(r.message).finish()):null,lookups}
 }
 // processMessageAddon over a received add-on, as upstream's socket hands it a
 // decoded message: a plain envelope with the key's runtime properties.
 const eventCases=[]
 async function events(c,buffered){
  const keys=new Map(),keyStore={get:async(type,ids)=>Object.fromEntries(ids.filter(id=>keys.has(id)).map(id=>[id,keys.get(id)])),set:async d=>{for(const [id,v] of Object.entries(d['message-secret']??{}))v?keys.set(id,v):keys.delete(id)}}
  const me=c.me,store=new S.MessageSecretStore(keyStore,()=>me.id,undefined,undefined)
  for(const s of c.stored)store.remember(s.key,proto.Message.decode(Buffer.from(s.message,'hex')),s.timestampS??undefined)
  await store.flush()
  const app=[],getMessage=async key=>{app.push(keyJson(key));const found=c.app.find(a=>sameKey(a.key,key));if(found?.message==='throw')throw Error('lookup failed');return found?.message?proto.Message.decode(Buffer.from(found.message,'hex')):undefined}
  const msg=proto.WebMessageInfo.decode(Buffer.from(c.message,'hex')),key=Object.fromEntries(Object.entries({...proto.MessageKey.toObject(msg.key),...c.alt}).filter(([,v])=>v!=null))
  const message={key,...(msg.messageTimestamp==null?{}:{messageTimestamp:toNum(msg.messageTimestamp)}),message:msg.message}
  const out=[],logs=[],log=level=>(o,m)=>{if(typeof m==='string'&&/addon|edit/.test(m))logs.push({level,msg:m,reason:o?.reason??null})}
  const logger={debug:log('debug'),warn:log('warn'),trace(){},info(){},error:log('error'),child(){return logger}}
  const ev=buffered?makeEventBuffer({debug(){},trace(){},info(){},warn(){},error(){},child(){return this}}):{emit:(name,data)=>out.push({name,data:JSON.parse(JSON.stringify(data))})}
  if(buffered){ev.process(map=>{for(const [name,data] of Object.entries(map))out.push({name,data:JSON.parse(JSON.stringify(data))})});ev.buffer();ev.emit('messages.upsert',{messages:[message],type:'notify'})}
  await processAddonBranch(message,{ev,creds:{me},signalRepository:{lidMapping:{getLIDForPN:async jid=>lidMap[jid]??null,getPNForLID:async jid=>pnMap[jid]??null}},getMessage,logger,upsertType:'notify',messageSecretStore:store})
  if(buffered){ev.flush();await new Promise(r=>setTimeout(r,0))}
  await store.flush()
  return {events:out,logs,app,secrets:[...keys.keys()].sort()}
 }
 async function add(c){
  c.stored=(c.stored??[]).map(s=>({key:s.key,message:hex(proto.Message.encode(proto.Message.fromObject(parentMessage(s.secret))).finish()),timestampS:s.timestampS??null}))
  c.app=(c.app??[]).map(a=>({key:a.key,message:a.message==='throw'?'throw':a.message===null?null:hex(proto.Message.encode(proto.Message.fromObject(a.message??parentMessage(a.secret))).finish())}))
  c.me??=ME
  const {raw,...rest}=c
  cases.push({...rest,baseline:await run(A.baseline,rest),master:await run(A.master,rest)})
  if(raw!==undefined)eventCases.push({name:c.name,me:c.me,alt:c.alt,raw,message:c.message,stored:c.stored,app:c.app,unbuffered:await events(rest,false),buffered:await events(rest,true)})
 }
 // A received add-on: encrypts `plain` for `pair` under the parent `enc.secret`, wraps it as `kind`, and cleans the message.
 async function addon(c){
  const {kind}=c,enc={secret:c.stored?.[0]?.secret??c.app?.find(a=>typeof a.secret==="number")?.secret??1,id:c.target?.id,useCase:USE[kind],...c.enc}
  const bytes=c.plainBytes??(TYPES[kind]??proto.Message).encode((TYPES[kind]??proto.Message).fromObject(c.plain??{})).finish()
  let payload=c.payload??Buffer.from(crypto.encryptAddon(bytes,typeof enc.secret==='number'?secret(enc.secret):enc.secret,c.iv??IV,enc.id??'',{originalSender:c.pair[0],addonSender:c.pair[1]},enc.useCase))
  if(c.tamper)payload[0]^=1
  const iv=c.iv??IV,target=c.target
  const content=c.content?c.content({target,payload,iv}):kind==='pollVote'?{pollUpdateMessage:{pollCreationMessageKey:target,vote:{encPayload:payload,encIv:iv},senderTimestampMs:1700000000000}}
   :kind==='encReaction'?{encReactionMessage:{targetMessageKey:target,encPayload:payload,encIv:iv}}
   :kind==='encComment'?{encCommentMessage:{targetMessageKey:target,encPayload:payload,encIv:iv}}
   :kind==='eventResponse'?{encEventResponseMessage:{eventCreationMessageKey:target,encPayload:payload,encIv:iv}}
   :{secretEncryptedMessage:{targetMessageKey:target,encPayload:payload,encIv:iv,secretEncType:ENC_TYPE[kind]}}
  const message=proto.WebMessageInfo.fromObject({key:c.key,message:c.wrap?c.wrap(content):content,...(c.timestamp===null?{}:{messageTimestamp:c.timestamp??1700000000})})
  const raw=hex(proto.WebMessageInfo.encode(message).finish())
  cleanMessage(message,(c.me??ME).id,(c.me??ME).lid)
  await add({name:c.name,me:c.me,alt:c.alt??{},message:hex(proto.WebMessageInfo.encode(message).finish()),stored:c.stored,app:c.app,raw})
 }
 // A Meta AI reply.
 async function bot(c){
  const enc={secret:1,...c.enc}
  const plain=c.plainBytes??proto.Message.encode(proto.Message.fromObject(c.plain??{conversation:'bot reply'})).finish()
  let payload=Buffer.from(crypto.encryptBotMessage(plain,secret(enc.secret),c.iv??IV,{msgId:enc.msgId,targetSender:enc.targetSender,botJid:enc.botJid}))
  if(c.tamper)payload[0]^=1
  const ciphertext=c.ciphertext??hex(proto.MessageSecretMessage.encode({version:1,encIv:c.iv??IV,encPayload:payload}).finish())
  const {enc:_,plain:__,plainBytes:___,iv:____,tamper:_____,...rest}=c
  await add({...rest,bot:{...c.bot,ciphertext}})
 }

 const A1='200@s.whatsapp.net',A1L='2000@lid',B='300@s.whatsapp.net',BL='3000@lid',C='400@s.whatsapp.net',CL='4000@lid',G='g@g.us',MEPN='100@s.whatsapp.net',MELID='1000@lid'
 const opts={selectedOptions:[Buffer.alloc(32,7),Buffer.alloc(32,8)]}
 // Poll votes on our poll in a 1:1 chat, the vote encrypted under each JID pair.
 const ourPoll={remoteJid:A1,fromMe:true,id:'POLL1'},theirView={remoteJid:MEPN,fromMe:false,id:'POLL1'}
 for(const [label,pair] of [['lid/lid',[MELID,A1L]],['pn/pn',[MEPN,A1]],['lid/pn',[MELID,A1]],['pn/lid',[MEPN,A1L]],['our device/pn',['100:7@s.whatsapp.net',A1]],['wrong pair',[MEPN,B]]])
  await addon({name:`poll vote on our poll, ${label}`,kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},alt:{remoteJidAlt:A1L},target:theirView,pair,plain:opts,stored:[{key:ourPoll,secret:1,timestampS:1000}]})
 await addon({name:'poll vote, no alt known, mapping asked',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, me without a LID',me:NOLID,kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MEPN,A1],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, me without a LID, lid pair fails',me:NOLID,kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote from a device',kind:'pollVote',key:{remoteJid:'200:3@s.whatsapp.net',fromMe:false,id:'V1'},alt:{remoteJidAlt:'2000:3@lid'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, tampered',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,tamper:true,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, wrong use case',kind:'pollVote',enc:{useCase:'Event Response'},key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, wrong secret',kind:'pollVote',enc:{secret:2},key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, bad option hash',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:{selectedOptions:[Buffer.alloc(32,7),Buffer.alloc(31,8)]},stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, no options',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:{},stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, undecodable',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plainBytes:Buffer.from([0x0a,0xff]),stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, empty plaintext',kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plainBytes:Buffer.alloc(0),stored:[{key:ourPoll,secret:1}]})
 // The chat in LID form: the parent was stored under the PN chat, found by the alternate key.
 await addon({name:'poll vote in the LID chat, parent stored under PN',kind:'pollVote',key:{remoteJid:A1L,fromMe:false,id:'V2'},alt:{remoteJidAlt:A1},target:{remoteJid:MELID,fromMe:false,id:'POLL1'},pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote in the LID chat, mapping only',kind:'pollVote',key:{remoteJid:A1L,fromMe:false,id:'V2'},target:{remoteJid:MELID,fromMe:false,id:'POLL1'},pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'poll vote, mapping with a device',kind:'pollVote',key:{remoteJid:'500@s.whatsapp.net',fromMe:false,id:'V3'},target:{remoteJid:MEPN,fromMe:false,id:'POLL5'},pair:[MELID,'5000@lid'],plain:opts,stored:[{key:{remoteJid:'5000@lid',fromMe:true,id:'POLL5'},secret:1}]})
 await addon({name:'poll vote, LID to PN mapping with a device',kind:'pollVote',key:{remoteJid:'5000@lid',fromMe:false,id:'V3'},target:{remoteJid:MELID,fromMe:false,id:'POLL5'},pair:[MEPN,'500@s.whatsapp.net'],plain:opts,stored:[{key:{remoteJid:'500@s.whatsapp.net',fromMe:true,id:'POLL5'},secret:1}]})
 // Groups: their poll, someone else's, ours.
 await addon({name:'group vote on their own poll, parent under PN participant',kind:'pollVote',key:{remoteJid:G,participant:BL,fromMe:false,id:'V4'},alt:{participantAlt:B},target:{remoteJid:G,fromMe:true,id:'POLL2'},pair:[BL,BL],plain:opts,stored:[{key:{remoteJid:G,participant:B,fromMe:false,id:'POLL2'},secret:3}]})
 await addon({name:'group vote on a third poll',kind:'pollVote',key:{remoteJid:G,participant:BL,fromMe:false,id:'V5'},alt:{participantAlt:B},target:{remoteJid:G,participant:A1L,fromMe:false,id:'POLL3'},pair:[A1L,BL],plain:opts,stored:[{key:{remoteJid:G,participant:A1L,fromMe:false,id:'POLL3'},secret:4}]})
 await addon({name:'group vote on our poll',kind:'pollVote',key:{remoteJid:G,participant:'3000:5@lid',fromMe:false,id:'V6'},alt:{participantAlt:'300:5@s.whatsapp.net'},target:{remoteJid:G,participant:MELID,fromMe:false,id:'POLL4'},pair:[MELID,BL],plain:opts,stored:[{key:{remoteJid:G,fromMe:true,id:'POLL4'},secret:5}]})
 await addon({name:'group vote, unmapped voter, pn pair',kind:'pollVote',key:{remoteJid:G,participant:C,fromMe:false,id:'V7'},target:{remoteJid:G,participant:MEPN,fromMe:false,id:'POLL4'},pair:[MEPN,C],plain:opts,stored:[{key:{remoteJid:G,fromMe:true,id:'POLL4'},secret:5}]})
 // Hosted JIDs.
 await addon({name:'hosted 1:1 vote',kind:'pollVote',key:{remoteJid:'200@hosted',fromMe:false,id:'V8'},target:{remoteJid:MEPN,fromMe:false,id:'POLL1'},pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'hosted LID group voter, stored pair',kind:'pollVote',key:{remoteJid:G,participant:'3000@hosted.lid',fromMe:false,id:'V9'},target:{remoteJid:G,participant:'300@hosted',fromMe:false,id:'POLL6'},pair:['300@hosted',BL],plain:opts,stored:[{key:{remoteJid:G,participant:'300@hosted',fromMe:false,id:'POLL6'},secret:6}]})
 await addon({name:'hosted target participant, pn pair',kind:'pollVote',key:{remoteJid:G,participant:BL,fromMe:false,id:'V10'},target:{remoteJid:G,participant:'200@hosted',fromMe:false,id:'POLL7'},pair:[A1,B],plain:opts,stored:[{key:{remoteJid:G,participant:A1,fromMe:false,id:'POLL7'},secret:7}]})
 // Our own add-ons (another of our devices), on their parents and on ours.
 await addon({name:'our vote on their poll',kind:'pollVote',key:{remoteJid:A1,fromMe:true,id:'V11'},target:{remoteJid:A1,fromMe:false,id:'POLL8'},pair:[A1L,MELID],plain:opts,stored:[{key:{remoteJid:A1,fromMe:false,id:'POLL8'},secret:8}]})
 await addon({name:'our vote on our poll',kind:'pollVote',key:{remoteJid:A1,fromMe:true,id:'V12'},target:{remoteJid:A1,fromMe:true,id:'POLL1'},pair:[MEPN,MEPN],plain:opts,stored:[{key:ourPoll,secret:1}]})
 await addon({name:'our vote in a group',kind:'pollVote',key:{remoteJid:G,fromMe:true,id:'V13'},target:{remoteJid:G,participant:BL,fromMe:false,id:'POLL2'},pair:[BL,MELID],plain:opts,stored:[{key:{remoteJid:G,participant:B,fromMe:false,id:'POLL2'},secret:3}]})
 // Encrypted reactions.
 const ourMsg={remoteJid:A1,fromMe:true,id:'MSG1'},theirMsg={remoteJid:MEPN,fromMe:false,id:'MSG1'}
 await addon({name:'reaction',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plain:{text:'👍',senderTimestampMs:1700000000123},stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction, timestamp 0',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plain:{text:'👍',senderTimestampMs:0},stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction without a timestamp',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plain:{text:'👍'},stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction, invalid UTF-8 text',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plainBytes:Buffer.from([0x12,0x02,0xc3,0x28,0x20,0x01]),stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction, wrong wire type',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plainBytes:Buffer.from([0x0a,0x00,0x22,0x00]),stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction, truncated',kind:'encReaction',key:{remoteJid:A1,fromMe:false,id:'R1'},target:theirMsg,pair:[MELID,A1L],plainBytes:Buffer.from([0x12,0x05,0x61]),stored:[{key:ourMsg,secret:9}]})
 await addon({name:'reaction pair as stored, hosted chat',kind:'encReaction',key:{remoteJid:'2000@hosted.lid',fromMe:false,id:'R2'},target:{remoteJid:MEPN,fromMe:false,id:'MSG1'},pair:[MEPN,A1L],plain:{text:'x',senderTimestampMs:1},stored:[{key:{remoteJid:A1L,fromMe:true,id:'MSG1'},secret:9}]})
 // Comments and their secret.
 const comment=(name,plain,extra={})=>addon({name,kind:'encComment',key:{remoteJid:G,participant:A1L,fromMe:false,id:'C1'},alt:{participantAlt:A1},target:{remoteJid:G,fromMe:true,id:'POST1'},pair:[A1L,A1L],plain,stored:[{key:{remoteJid:G,participant:A1,fromMe:false,id:'POST1'},secret:10}],...extra})
 await comment('comment with its own secret',{conversation:'hi',messageContextInfo:{messageSecret:secret(11)}},{wrap:c=>({...c,messageContextInfo:{messageSecret:secret(12)}})})
 await comment('comment inherits the envelope secret',{conversation:'hi'},{wrap:c=>({...c,messageContextInfo:{messageSecret:secret(12)}})})
 await comment('comment inherits from inside a wrapper',{conversation:'hi'},{wrap:c=>({ephemeralMessage:{message:{...c,messageContextInfo:{messageSecret:secret(13)}}}})})
 await comment('comment, outer secret wins over the wrapped one',{conversation:'hi',messageContextInfo:{}},{wrap:c=>({messageContextInfo:{messageSecret:secret(14)},ephemeralMessage:{message:{...c,messageContextInfo:{messageSecret:secret(13)}}}})})
 await comment('comment, empty own secret kept',{conversation:'hi',messageContextInfo:{messageSecret:Buffer.alloc(0)}},{wrap:c=>({...c,messageContextInfo:{messageSecret:secret(12)}})})
 await comment('comment, empty outer secret',{extendedTextMessage:{text:'hi'}},{wrap:c=>({...c,messageContextInfo:{messageSecret:Buffer.alloc(0)}})})
 await comment('comment without any secret',{conversation:'hi'})
 await comment('comment, invalid UTF-8',null,{plainBytes:Buffer.from([0x0a,0x01,0xff])})
 // Event responses: from the store and from the app.
 const ourEvent={remoteJid:G,fromMe:true,id:'EV1'},resp={response:1,timestampMs:1700000000999,extraGuestCount:2}
 await addon({name:'event response from the store',kind:'eventResponse',key:{remoteJid:G,participant:BL,fromMe:false,id:'ER1'},alt:{participantAlt:B},target:{remoteJid:G,participant:MELID,fromMe:false,id:'EV1'},pair:[MELID,BL],plain:resp,stored:[{key:ourEvent,secret:15}]})
 await addon({name:'event response, app parent',kind:'eventResponse',key:{remoteJid:G,participant:BL,fromMe:false,id:'ER1'},alt:{participantAlt:B},target:{remoteJid:G,participant:MELID,fromMe:false,id:'EV1'},pair:[MEPN,B],plain:resp,app:[{key:ourEvent,secret:15}]})
 const theirEvent={remoteJid:A1,fromMe:false,id:'EV2'},ev2={name:'event response, parent',kind:'eventResponse',key:{remoteJid:A1,fromMe:true,id:'ER2'},target:theirEvent,pair:[A1L,MELID],plain:resp}
 await addon({...ev2,name:'app parent found under the alt key',app:[{key:{...theirEvent,remoteJid:A1L},secret:16}]})
 await addon({...ev2,name:'app parent without a secret, alt has one',app:[{key:theirEvent,message:{conversation:'no secret'}},{key:{...theirEvent,remoteJid:A1L},secret:16}]})
 await addon({...ev2,name:'app parent with an empty secret, alt has one',app:[{key:theirEvent,secret:Buffer.alloc(0)},{key:{...theirEvent,remoteJid:A1L},secret:16}]})
 await addon({...ev2,name:'app parent with a 16-byte secret, alt has one',app:[{key:theirEvent,secret:Buffer.alloc(16,1)},{key:{...theirEvent,remoteJid:A1L},secret:16}]})
 await addon({...ev2,name:'app parent without a secret, none under alt',app:[{key:theirEvent,message:{conversation:'no secret'}}]})
 await addon({...ev2,name:'app parent with an empty secret only',app:[{key:theirEvent,secret:Buffer.alloc(0)}]})
 await addon({...ev2,name:'app parent with a 16-byte secret only',app:[{key:theirEvent,secret:Buffer.alloc(16,1)}]})
 await addon({...ev2,name:'app parent with a 33-byte secret under alt',app:[{key:{...theirEvent,remoteJid:A1L},secret:Buffer.alloc(33,1)}]})
 await addon({...ev2,name:'app lookup throws, alt found',app:[{key:theirEvent,message:'throw'},{key:{...theirEvent,remoteJid:A1L},secret:16}]})
 await addon({...ev2,name:'app parent secret inside a wrapper',enc:{secret:16},app:[{key:theirEvent,message:{ephemeralMessage:{message:parentMessage(16)}}}]})
 await addon({...ev2,name:'stored parent wins over the app',stored:[{key:theirEvent,secret:16}],app:[{key:theirEvent,secret:17}]})
 await addon({...ev2,name:'stored under alt wins over the app',stored:[{key:{...theirEvent,remoteJid:A1L},secret:16}],app:[{key:theirEvent,secret:17}]})
 await addon({...ev2,name:'parent missing'})
 await addon({...ev2,name:'parent missing, unmapped chat',key:{remoteJid:C,fromMe:true,id:'ER3'},target:{remoteJid:C,fromMe:false,id:'EV3'}})
 // Edits: authors, windows, payload.
 const edit=(kind,name,extra)=>addon({kind,key:{remoteJid:A1,fromMe:false,id:'E1'},alt:{remoteJidAlt:A1L},target:{remoteJid:A1,fromMe:true,id:'TM1'},pair:[A1L,A1L],plain:{protocolMessage:{type:14,key:{remoteJid:MEPN,fromMe:true,id:'TM1'},editedMessage:{conversation:'edited'},timestampMs:1700000001000}},stored:[{key:{remoteJid:A1,fromMe:false,id:'TM1'},secret:18,timestampS:1000}],...extra,name:`${kind}: ${name}`})
 for(const kind of ['eventEdit','messageEdit','pollEdit','pollAddOption']){
  await edit(kind,'by the author',{timestamp:1100})
  await edit(kind,'by someone else',{key:{remoteJid:G,participant:BL,fromMe:false,id:'E1'},target:{remoteJid:G,participant:A1L,fromMe:false,id:'TM1'},pair:[A1L,BL],stored:[{key:{remoteJid:G,participant:A1L,fromMe:false,id:'TM1'},secret:18,timestampS:1000}]})
 }
 await edit('messageEdit','author in LID form, parent in PN',{key:{remoteJid:G,participant:A1L,fromMe:false,id:'E1'},target:{remoteJid:G,participant:A1,fromMe:false,id:'TM1'},stored:[{key:{remoteJid:G,participant:A1,fromMe:false,id:'TM1'},secret:18,timestampS:1000}],timestamp:1100})
 await edit('messageEdit','unresolvable mixed forms',{key:{remoteJid:G,participant:CL,fromMe:false,id:'E1'},target:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},pair:[C,C],stored:[{key:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},secret:18,timestampS:1000}]})
 await edit('messageEdit','by another unmapped user',{key:{remoteJid:G,participant:'600@s.whatsapp.net',fromMe:false,id:'E1'},target:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},pair:[C,'600@s.whatsapp.net'],stored:[{key:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},secret:18,timestampS:1000}]})
 await edit('messageEdit','unmapped author, parent under the hosted form',{key:{remoteJid:G,participant:C,fromMe:false,id:'E1'},target:{remoteJid:G,participant:'400@hosted',fromMe:false,id:'TM1'},pair:[C,C],stored:[{key:{remoteJid:G,participant:'400@hosted',fromMe:false,id:'TM1'},secret:18,timestampS:1000}],timestamp:1100})
 await edit('messageEdit','same unmapped user twice',{key:{remoteJid:G,participant:C,fromMe:false,id:'E1'},target:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},pair:[C,C],stored:[{key:{remoteJid:G,participant:C,fromMe:false,id:'TM1'},secret:18,timestampS:1000}],timestamp:1100})
 await edit('messageEdit','our edit of our message',{key:{remoteJid:A1,fromMe:true,id:'E1'},target:{remoteJid:A1,fromMe:true,id:'TM2'},pair:[MELID,MELID],plain:{protocolMessage:{type:14,key:{id:'TM2'},editedMessage:{conversation:'e'}}},stored:[{key:{remoteJid:A1,fromMe:true,id:'TM2'},secret:19,timestampS:1000}],timestamp:2199})
 await edit('messageEdit','our edit of their message',{key:{remoteJid:A1,fromMe:true,id:'E1'},target:{remoteJid:A1,fromMe:false,id:'TM1'},pair:[MELID,MELID]})
 for(const [label,timestamp] of [['just inside the window',2199],['at the window',2200],['well outside',99999],['timestamp 0',0]])
  await edit('messageEdit',label,{timestamp})
 await edit('eventEdit','outside the message-edit window',{timestamp:99999})
 await edit('messageEdit','parent stored without a timestamp',{timestamp:99999,stored:[{key:{remoteJid:A1,fromMe:false,id:'TM1'},secret:18}]})
 await edit('messageEdit','parent from the app, outside the window',{timestamp:99999,stored:[],app:[{key:{remoteJid:A1,fromMe:false,id:'TM1'},secret:18}]})
 await edit('messageEdit','edited key id mismatch',{plain:{protocolMessage:{type:14,key:{id:'OTHER'},editedMessage:{conversation:'e'}}},timestamp:1100})
 await edit('messageEdit','edited key id mismatch, outside the window',{plain:{protocolMessage:{type:14,key:{id:'OTHER'},editedMessage:{conversation:'e'}}},timestamp:99999})
 await edit('pollEdit','edited key id empty',{plain:{protocolMessage:{type:14,key:{id:''}}}})
 await edit('pollEdit','no protocol message',{plain:{conversation:'x'}})
 await edit('pollAddOption','edited key id mismatch is not checked',{plain:{protocolMessage:{key:{id:'OTHER'}},pollAddOptionMessage:{addOption:{optionName:'new'}}}})
 await edit('messageEdit','by someone else, parent missing',{key:{remoteJid:G,participant:BL,fromMe:false,id:'E1'},target:{remoteJid:G,participant:A1L,fromMe:false,id:'TM1'},stored:[]})
 // Detection and envelopes.
 const vote={kind:'pollVote',key:{remoteJid:A1,fromMe:false,id:'V1'},target:theirView,pair:[MELID,A1L],plain:opts,stored:[{key:ourPoll,secret:1}]}
 await addon({...vote,name:'vote inside ephemeralMessage',wrap:c=>({ephemeralMessage:{message:c}})})
 await addon({...vote,name:'vote inside viewOnceMessageV2 inside ephemeralMessage',wrap:c=>({ephemeralMessage:{message:{viewOnceMessageV2:{message:c}}}})})
 await addon({...vote,name:'vote and an encrypted reaction at once',content:({target,payload,iv})=>({pollUpdateMessage:{pollCreationMessageKey:target,vote:{encPayload:payload,encIv:iv}},encReactionMessage:{targetMessageKey:target,encPayload:payload,encIv:iv}})})
 await addon({...vote,name:'reaction and a secret-encrypted edit at once',kind:'encReaction',plain:{text:'x',senderTimestampMs:1},content:({target,payload,iv})=>({secretEncryptedMessage:{targetMessageKey:target,encPayload:payload,encIv:iv,secretEncType:2},encReactionMessage:{targetMessageKey:target,encPayload:payload,encIv:iv}})})
 for(const [label,type] of [['absent',undefined],['0',0],['3 (schedule)',3],['6',6]])
  await addon({...vote,name:`secretEncType ${label}`,kind:'messageEdit',content:({target,payload,iv})=>({secretEncryptedMessage:{targetMessageKey:target,encPayload:payload,encIv:iv,...(type===undefined?{}:{secretEncType:type})}})})
 await addon({...vote,name:'no add-on',content:()=>({conversation:'plain'})})
 // What each kind emits around missing times (master 91aa7e8d for votes).
 for(const [label,ts] of [['absent',undefined],['0',0],['1',1]])
  await addon({...vote,name:`vote, senderTimestampMs ${label}`,content:({target,payload,iv})=>({pollUpdateMessage:{pollCreationMessageKey:target,vote:{encPayload:payload,encIv:iv},...(ts===undefined?{}:{senderTimestampMs:ts})}})})
 await addon({...vote,name:'vote, no envelope timestamp',timestamp:null})
 // processMessage's branch order: a protocol message comes first.
 await addon({...vote,name:'vote beside a protocol message',content:({target,payload,iv})=>({pollUpdateMessage:{pollCreationMessageKey:target,vote:{encPayload:payload,encIv:iv}},protocolMessage:{type:3,ephemeralExpiration:60}})})
 await addon({...vote,name:'vote beside a reaction',content:({target,payload,iv})=>({pollUpdateMessage:{pollCreationMessageKey:target,vote:{encPayload:payload,encIv:iv}},reactionMessage:{key:target,text:'x',senderTimestampMs:1}})})
 await addon({...vote,name:'encrypted reaction beside a protocol message',kind:'encReaction',plain:{text:'x',senderTimestampMs:1},content:({target,payload,iv})=>({encReactionMessage:{targetMessageKey:target,encPayload:payload,encIv:iv},protocolMessage:{type:3,ephemeralExpiration:60}})})
 await addon({name:'event response without a timestamp',kind:'eventResponse',key:{remoteJid:A1,fromMe:true,id:'ER2'},target:theirEvent,pair:[A1L,MELID],plain:{response:2},stored:[{key:theirEvent,secret:16}]})
 await addon({name:'event response, timestamp 0',kind:'eventResponse',key:{remoteJid:A1,fromMe:true,id:'ER2'},target:theirEvent,pair:[A1L,MELID],plain:{response:3,timestampMs:0},stored:[{key:theirEvent,secret:16}]})
 await edit('messageEdit','no edit time nor envelope time',{plain:{protocolMessage:{type:14,key:{id:'TM1'},editedMessage:{conversation:'e'}}},timestamp:null})
 await edit('eventEdit','edit time 0, envelope time',{plain:{protocolMessage:{type:14,key:{id:'TM1'},editedMessage:{conversation:'e'},timestampMs:0}},timestamp:1500})
 await addon({name:'reaction with a grouping key, from a group',kind:'encReaction',key:{remoteJid:G,participant:BL,fromMe:false,id:'R5'},alt:{participantAlt:B},target:{remoteJid:G,participant:MELID,fromMe:false,id:'MSG2'},pair:[MELID,BL],plain:{text:'🎉',groupingKey:'🎉',senderTimestampMs:5},stored:[{key:{remoteJid:G,fromMe:true,id:'MSG2'},secret:9}]})
 await addon({name:'comment in a 1:1 chat, ephemeral envelope',kind:'encComment',key:{remoteJid:A1,fromMe:false,id:'C2'},alt:{remoteJidAlt:A1L},target:{remoteJid:MEPN,fromMe:false,id:'MSG1'},pair:[MELID,A1L],plain:{extendedTextMessage:{text:'c',contextInfo:{expiration:86400}}},stored:[{key:ourMsg,secret:9}],wrap:c=>({...c,messageContextInfo:{messageSecret:secret(30)}})})
 await addon({...vote,name:'IV of 11 bytes',iv:Buffer.alloc(11,9),payload:Buffer.alloc(32,1)})
 await addon({...vote,name:'IV of 13 bytes',iv:Buffer.alloc(13,9),payload:Buffer.alloc(32,1)})
 await addon({...vote,name:'payload of 15 bytes',payload:Buffer.alloc(15,1)})
 await addon({...vote,name:'payload of 16 bytes',payload:Buffer.alloc(16,1)})
 await addon({...vote,name:'vote without enc fields',content:({target})=>({pollUpdateMessage:{pollCreationMessageKey:target,vote:{}}})})
 await addon({...vote,name:'vote without vote',content:({target})=>({pollUpdateMessage:{pollCreationMessageKey:target}})})
 const own={...vote,key:{remoteJid:A1,fromMe:true,id:'V1'}}
 await addon({...own,name:'our vote without a target key',content:({payload,iv})=>({pollUpdateMessage:{vote:{encPayload:payload,encIv:iv}}})})
 await addon({...own,name:'our reaction, target key without id',kind:'encReaction',content:({payload,iv})=>({encReactionMessage:{targetMessageKey:{remoteJid:A1},encPayload:payload,encIv:iv}})})
 await addon({...own,name:'our reaction, target key without chat',kind:'encReaction',content:({payload,iv})=>({encReactionMessage:{targetMessageKey:{id:'MSG1'},encPayload:payload,encIv:iv}})})
 await addon({...own,name:'our reaction, target key with empty chat',kind:'encReaction',content:({payload,iv})=>({encReactionMessage:{targetMessageKey:{id:'MSG1',remoteJid:''},encPayload:payload,encIv:iv}})})
 await addon({...vote,name:'add-on from an empty chat',key:{remoteJid:'',fromMe:false,id:'V1'},target:{remoteJid:G,fromMe:true,id:'POLL1'}})

 // Meta AI replies.
 const META='867051314767696@bot',ourPrompt={remoteJid:META,fromMe:true,id:'Q1'},rkey={remoteJid:META,fromMe:false,id:'R1'}
 const metaBot=(name,enc,extra={})=>bot({name,key:rkey,bot:{author:META,targetId:'Q1'},enc:{msgId:'R1',botJid:META,...enc},stored:[{key:ourPrompt,secret:20}],...extra})
 await metaBot('Meta AI reply under our LID',{targetSender:MELID,secret:20})
 await metaBot('Meta AI reply under our PN',{targetSender:MEPN,secret:20})
 await metaBot('Meta AI reply, me without a LID',{targetSender:MEPN,secret:20},{me:NOLID})
 await metaBot('Meta AI reply, me without a LID, LID key',{targetSender:MELID,secret:20},{me:NOLID})
 await metaBot('Meta AI reply under our device JID',{targetSender:'1000:7@lid',secret:20})
 await metaBot('Meta AI reply, tampered',{targetSender:MELID,secret:20},{tamper:true})
 await metaBot('Meta AI reply, wrong secret',{targetSender:MELID,secret:21})
 await metaBot('Meta AI reply, undecodable',{targetSender:MELID,secret:20},{plainBytes:Buffer.from([0x0a,0x05,0x61])})
 await metaBot('Meta AI reply, invalid UTF-8',{targetSender:MELID,secret:20},{plainBytes:Buffer.from([0x0a,0x01,0xff])})
 await metaBot('Meta AI reply, parent missing',{targetSender:MELID,secret:20},{stored:[]})
 await metaBot('Meta AI reply, app parent',{targetSender:MELID,secret:20},{stored:[],app:[{key:ourPrompt,secret:20}]})
 await metaBot('Meta AI reply, app parent without a secret',{targetSender:MELID,secret:20},{stored:[],app:[{key:ourPrompt,message:{conversation:'x'}}]})
 await metaBot('Meta AI reply, app parent with a 16-byte secret',{targetSender:MELID,secret:20},{stored:[],app:[{key:ourPrompt,secret:Buffer.alloc(16,2)}]})
 await metaBot('Meta AI reply, target_chat_jid',{targetSender:MELID,secret:20},{key:{...rkey,remoteJid:'867051314767696:1@bot'},bot:{author:META,targetId:'Q1',targetChatJid:META}})
 await metaBot('Meta AI reply, no target_id',{targetSender:MELID,secret:20},{bot:{author:META,targetId:''}})
 await metaBot('Meta AI reply, garbage envelope',{targetSender:MELID,secret:20},{ciphertext:'ff'})
 await metaBot('Meta AI reply, empty envelope',{targetSender:MELID,secret:20},{ciphertext:''})
 await metaBot('Meta AI reply, IV of 11 bytes',{targetSender:MELID,secret:20},{ciphertext:hex(proto.MessageSecretMessage.encode({encIv:Buffer.alloc(11),encPayload:Buffer.alloc(32)}).finish())})
 await metaBot('Meta AI reply, payload of 15 bytes',{targetSender:MELID,secret:20},{ciphertext:hex(proto.MessageSecretMessage.encode({encIv:Buffer.alloc(12),encPayload:Buffer.alloc(15)}).finish())})
 await metaBot('Meta AI reply, no key id, edit target only',{msgId:'E1',targetSender:MELID,secret:20},{key:{...rkey,id:''},bot:{author:META,targetId:'Q1',editTargetId:'E1'}})
 await metaBot('Meta AI reply, no key id nor edit target',{msgId:'R1',targetSender:MELID,secret:20},{key:{...rkey,id:''}})
 for(const editType of ['first','full','inner','last',undefined]){
  await metaBot(`Meta AI edit ${editType??'without a type'}, keyed by the edit target`,{msgId:'E1',targetSender:MELID,secret:20},{bot:{author:META,targetId:'Q1',editTargetId:'E1',...(editType?{editType}:{})}})
  await metaBot(`Meta AI edit ${editType??'without a type'}, keyed by the message id`,{msgId:'R1',targetSender:MEPN,secret:20},{bot:{author:META,targetId:'Q1',editTargetId:'E1',...(editType?{editType}:{})}})
 }
 await metaBot('Meta AI edit, edit target equals the id',{msgId:'R1',targetSender:MELID,secret:20},{bot:{author:META,targetId:'Q1',editTargetId:'R1',editType:'inner'}})
 // Phone-number bots and other authors.
 for(const author of ['13135550002@c.us','13135550002@s.whatsapp.net','13135550002:3@c.us','13135550002:3@s.whatsapp.net','13165550042@s.whatsapp.net','1313555000@s.whatsapp.net','13135550002@lid','200@s.whatsapp.net','2000@lid','12345@bot']){
  const chat=author.endsWith('@bot')?author:author.replace(/:\d+@/,'@').replace('@c.us','@s.whatsapp.net')
  await bot({name:`author ${author}`,key:{remoteJid:author,fromMe:false,id:'R2'},bot:{author,targetId:'Q2'},enc:{msgId:'R2',targetSender:author.endsWith('@bot')?MELID:MEPN,botJid:chat,secret:22},stored:[{key:{remoteJid:chat,fromMe:true,id:'Q2'},secret:22}]})
 }
 await bot({name:'PN bot keyed on our LID',key:{remoteJid:'13135550002@c.us',fromMe:false,id:'R2'},bot:{author:'13135550002@c.us',targetId:'Q2'},enc:{msgId:'R2',targetSender:MELID,botJid:'13135550002@s.whatsapp.net',secret:22},stored:[{key:{remoteJid:'13135550002@s.whatsapp.net',fromMe:true,id:'Q2'},secret:22}]})
 // target_sender_jid, groups and the chat's other form.
 const groupBot=(name,targetSenderJid,enc,extra={})=>bot({name,key:{remoteJid:G,participant:META,fromMe:false,id:'R3'},bot:{author:META,targetId:'Q3',targetChatJid:G,targetSenderJid},enc:{msgId:'R3',botJid:META,secret:23,...enc},stored:[{key:{remoteJid:G,fromMe:true,id:'Q3'},secret:23}],...extra})
 await groupBot('group reply to us, target sender our LID','1000:7@lid',{targetSender:MELID})
 await groupBot('group reply to us, target sender our PN, LID key',MEPN,{targetSender:MELID})
 await groupBot('group reply to us, target sender our PN, PN key',MEPN,{targetSender:MEPN})
 await groupBot('group reply to us, target sender our hosted LID','1000@hosted.lid',{targetSender:'1000@hosted.lid'})
 await groupBot('group reply to us, target sender our hosted LID, LID key','1000@hosted.lid',{targetSender:MELID})
 await groupBot('group reply to a member, LID','3000:2@lid',{targetSender:BL},{stored:[{key:{remoteJid:G,participant:BL,fromMe:false,id:'Q3'},secret:23}]})
 await groupBot('group reply to a member, PN key, parent under PN',BL,{targetSender:B},{stored:[{key:{remoteJid:G,participant:B,fromMe:false,id:'Q3'},secret:23}]})
 await groupBot('group reply to a hosted member, stored form','300@hosted',{targetSender:'300@hosted'},{stored:[{key:{remoteJid:G,participant:'300@hosted',fromMe:false,id:'Q3'},secret:23}]})
 await groupBot('group reply to an unmapped member',C,{targetSender:C},{stored:[{key:{remoteJid:G,participant:C,fromMe:false,id:'Q3'},secret:23}]})
 await groupBot('group reply without a target sender',undefined,{targetSender:MELID})
 await groupBot('group reply with an empty target sender','',{targetSender:MELID})
 const inline=(name,bot2,stored,enc={})=>bot({name,key:{remoteJid:C,participant:META,fromMe:false,id:'R4'},bot:{author:META,targetId:'Q4',...bot2},enc:{msgId:'R4',botJid:META,targetSender:MELID,secret:24,...enc},stored:stored.map(remoteJid=>({key:{remoteJid,fromMe:true,id:'Q4'},secret:24}))})
 await inline('inline reply, prompt under the PN chat',{targetChatJid:C,targetChatLid:CL},[C])
 await inline('inline reply, prompt under the LID chat',{targetChatJid:C,targetChatLid:CL},[CL])
 await inline('inline reply, prompt under both',{targetChatJid:C,targetChatLid:CL},[CL,C])
 await inline('inline reply, LID chat only',{targetChatLid:CL},[CL])
 await inline('inline reply, LID chat only, prompt under PN',{targetChatLid:CL},[C])
 await inline('inline reply, mapped chats',{targetChatJid:A1,targetChatLid:A1L},[A1])
 await inline('inline reply, mapped chats, prompt missing',{targetChatJid:A1,targetChatLid:A1L},[])
 await inline('inline reply, neither',{targetChatJid:C,targetChatLid:CL},[])
 await inline('inline reply to our message, target sender',{targetChatJid:C,targetChatLid:CL,targetSenderJid:'1000@hosted.lid'},[C],{targetSender:'1000@hosted.lid'})

 // buildAddonJidCandidates over forms with and without each part.
 const candidateOrders=[]
 const formSets=[{stored:'1@s.whatsapp.net',pn:'1@s.whatsapp.net',lid:'10@lid'},{stored:'10@lid',lid:'10@lid',pn:'1@s.whatsapp.net'},{stored:'1@hosted',pn:'1@s.whatsapp.net'},{stored:'10@lid',lid:'10@lid'},{stored:'x@bot'},{stored:'',pn:'1@s.whatsapp.net',lid:''},{stored:'2@s.whatsapp.net',pn:'2@s.whatsapp.net',lid:'20@lid'},{stored:'20@hosted.lid',lid:'20@lid',pn:'2@s.whatsapp.net'}]
 for(const original of formSets)for(const addon of formSets)candidateOrders.push({original,addon,pairs:A.master.buildAddonJidCandidates(original,addon).map(p=>[p.originalSender,p.addonSender])})
 const diff=cases.filter(c=>JSON.stringify(c.baseline)!==JSON.stringify(c.master)).map(c=>c.name)
 await writeFile('tests/fixtures/message_addons.json',JSON.stringify({lidMap,pnMap,masterDiffers:diff,candidateOrders,cases},null,1)+'\n')
 await writeFile('tests/fixtures/message_addon_events.json',JSON.stringify({lidMap,pnMap,cases:eventCases},null,1)+'\n')
 const ok=cases.filter(c=>c.master.ok).length
 console.log(`Generated ${cases.length} cases (${ok} decrypt under master); master differs from 7.3.1 in ${diff.length}:\n  ${diff.join('\n  ')}`)
 const reasons={};for(const c of cases)reasons[c.master.reason??'ok']=(reasons[c.master.reason??'ok']??0)+1;console.log(reasons)
}finally{await rm(temp,{recursive:true,force:true})}
