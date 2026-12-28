// sock.sendGroupHistory as upstream 7.3.1 runs it (roadmap track 12), from a built,
// runnable upstream 7.3.1 checkout (`pnpm install && pnpm build`), with the socket
// below messages-send stubbed as in generate-sticker-fixtures.mjs (track 11):
// encryption passes the plaintext through, groupMetadata answers from the case's
// rosters in turn, uploads go through a mocked fetch, and every <message> is acked
// (with the case's error, if any) right after it is sent. crypto.randomBytes gives
// 0x07 bytes (media key, bundle secret, IDs) and Date.now a fixed time.
// Node's zlib and flate2 compress differently, so an upload is recorded as its
// URL path and the GroupHistory plaintext it decrypts and inflates to, and the
// bundle's fileSha256/fileEncSha256 as whatever upstream computed (the Rust test
// checks them against its own upload).
//   node scripts/generate-group-history-socket-fixtures.mjs <upstream 7.3.1 checkout>
import {registerHooks,syncBuiltinESMExports} from 'node:module'
import crypto from 'node:crypto'
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {inflateSync} from 'node:zlib'
import {setImmediate as tick} from 'node:timers/promises'
const root=resolve(process.argv[2]??'../Baileys'),libDir=resolve(root,'packages/baileys/lib')
const lib=p=>pathToFileURL(resolve(libDir,p)).href
const NOW_MS=1_800_000_000_000,NOW=NOW_MS/1000,DAY=86400
const RealDate=Date
globalThis.Date=class extends RealDate{constructor(...a){super(...(a.length?a:[NOW_MS]))}static now(){return NOW_MS}}
crypto.randomBytes=n=>Buffer.alloc(n,7);syncBuiltinESMExports()
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const {unpadRandomMax16}=await import(lib('Utils/generics.js'))
const {getMediaKeys}=await import(lib('Utils/messages-media.js'))
const hex=b=>Buffer.from(b).toString('hex')
const E=m=>hex(proto.Message.encode(m).finish())
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const err=e=>({ok:false,status:e?.output?.statusCode??null,error:e.message,receivers:e?.data?.receivers??null})
const G='120363000000000000@g.us'
const ME='123456789:7@s.whatsapp.net',ME_LID='987654:7@lid'
const NEW='92222@lid',OLD='93333@lid',NEW_PN='22222@s.whatsapp.net'
const UPLOAD={url:'https://mmg.whatsapp.net/group-history-path',direct_path:'/group-history-path'}
const roster={id:G,addressingMode:'lid',participants:[{id:'987654@lid',admin:'admin'},{id:NEW,phoneNumber:NEW_PN},{id:OLD}]}
const without=(r,id)=>({...r,participants:r.participants.filter(p=>p.id!==id)})

const temp=await mkdtemp(join(tmpdir(),'baileys-group-history-send-'))
let cases=[]
try{
const stub=join(temp,'newsletter-stub.mjs')
await writeFile(stub,`import {EventEmitter} from 'node:events'
export const makeNewsletterSocket=()=>{const h=globalThis.__send;h.ev=new EventEmitter();h.ws=new EventEmitter();return {
 authState:{creds:{me:{id:${JSON.stringify(ME)},lid:${JSON.stringify(ME_LID)}},account:{details:Buffer.from([1]),accountSignatureKey:Buffer.from([2]),accountSignature:Buffer.from([3]),deviceSignature:Buffer.from([4])}},
  keys:{get:async()=>({}),set:async()=>{},transaction:async w=>w()}},
 groupMetadata:async jid=>{h.lookups++;const r=h.rosters.length>1?h.rosters.shift():h.rosters[0];if(!r||r.id!==jid)throw new Error('no group '+jid);return r},
 signalRepository:{lidMapping:{getLIDForPN:async()=>null,getPNForLID:async()=>null,getLIDsForPNs:async()=>[],storeLIDPNMappings:async()=>{}},
  validateSession:async()=>({exists:true}),
  encryptMessage:async({jid,data})=>{if(h.unencryptable.includes(jid))throw new Error('No session');return {type:'msg',ciphertext:data}},
  encryptGroupMessage:async({data})=>({ciphertext:data,senderKeyDistributionMessage:Buffer.from([9,9])}),hasSenderKey:async()=>true,getSenderKeyDistributionMessage:async()=>Buffer.from([9,9])},
 refreshMediaConn:async()=>({auth:'test-auth',ttl:60,hosts:[{hostname:'upload.example.test',maxContentLengthBytes:1048576}],fetchDate:new Date()}),
 serverProps:{},ev:h.ev,ws:h.ws,registerSocketEndHandler:f=>h.ends.push(f),registerConnectionEndHandler:f=>h.ends.push(f),
 sendNode:async n=>{h.sent.push(n);if(n.tag==='message'){const error=h.ackErrors.shift();setImmediate(()=>h.ws.emit('CB:ack,class:message',{tag:'ack',attrs:{from:n.attrs.to,id:n.attrs.id,class:'message',...(error?{error}:{})}}))}},
 query:async()=>({tag:'iq',attrs:{type:'result'}}),
 messageSecretStore:{remember(){},get:async()=>undefined,forget(){}},learnUsernames(){}}}`)
registerHooks({resolve(specifier,context,next){
 if(specifier==='./newsletter.js'&&context.parentURL?.endsWith('/Socket/messages-send.js'))return {url:pathToFileURL(stub).href,shortCircuit:true}
 return next(specifier,context)}})
const {DEFAULT_CONNECTION_CONFIG}=await import(lib('Defaults/index.js'))
const {makeMessagesRecvSocket}=await import(lib('Socket/messages-recv.js'))
const world={devices:{'987654@lid':[0,7],[NEW]:[0,2],[OLD]:[0],'94444@s.whatsapp.net':[0]},groups:{[G]:roster}}
const revive=v=>Buffer.isBuffer(v)?v:Array.isArray(v)?v.map(revive):v&&typeof v==='object'?(v.type==='Buffer'&&typeof v.data==='string'?Buffer.from(v.data,'base64'):Object.fromEntries(Object.entries(v).map(([k,x])=>[k,revive(x)]))):v
const plain=b=>{const m=proto.Message.decode(unpadRandomMax16(b));if(m.senderKeyDistributionMessage)m.senderKeyDistributionMessage.axolotlSenderKeyDistributionMessage=Buffer.alloc(0);return E(m)}
const shape=n=>{const out={tag:n.tag,attrs:{...n.attrs}}
 if(n.content instanceof Uint8Array)out.bytes=hex(n.content)
 else if(Array.isArray(n.content))out.content=n.content.map(shape)
 return out}
const record=n=>({tag:n.tag,attrs:n.attrs,content:(n.content??[]).filter(c=>c.tag!=='device-identity').map(c=>{
 if(c.tag==='enc'){const {type,...attrs}=c.attrs;return {tag:'enc',attrs:type==='skmsg'?c.attrs:attrs,plaintext:c.content?plain(c.content):null}}
 if(c.tag==='participants')return {tag:'participants',to:c.content.map(t=>{const e=t.content.find(x=>x.tag==='enc');const {type,...attrs}=e.attrs;return {jid:t.attrs.jid,attrs,plaintext:plain(e.content)}})}
 return shape(c)})})
const opened=async (body,mediaKey)=>{
 const {cipherKey,iv}=await getMediaKeys(mediaKey,'group-history')
 const d=crypto.createDecipheriv('aes-256-cbc',cipherKey,iv)
 return hex(inflateSync(Buffer.concat([d.update(body.subarray(0,-10)),d.final()])))
}
async function run(name,receivers,messages,options={},extra={}){
 const h=globalThis.__send={ends:[],sent:[],uploads:[],rosters:[...(extra.rosters??[roster])],lookups:0,unencryptable:extra.unencryptable??[],ackErrors:[...(extra.ackErrors??[])]}
 globalThis.Deno={}
 globalThis.fetch=async(url,init)=>{const body=Buffer.from(await new Response(init?.body).arrayBuffer());h.uploads.push({path:new URL(String(url)).pathname.replace(/[^/]*$/,''),body});return Response.json(extra.upload??UPLOAD)}
 const sock=makeMessagesRecvSocket({...DEFAULT_CONNECTION_CONFIG,emitOwnEvents:false,logger:silent,...(extra.cached?{cachedGroupMetadata:async()=>extra.cached}:{})})
 const devices={...world.devices,...(extra.devices??{})}
 for(const [user,ids] of Object.entries(devices)){const [u,server]=user.split('@');await sock.userDevicesCache.set(user,ids.map(device=>({user:u,device,server})))}
 let result
 try{
  const out=await sock.sendGroupHistory(extra.jid??G,receivers,revive(messages),revive(options))
  result={ok:true,bundle:E(out.bundle.message),bundleStatus:out.bundle.status??null,bundleTimestamp:Number(out.bundle.messageTimestamp),notice:out.notice?E(out.notice.message):null,noticeError:out.noticeError?.message??null,sharedMessageKeys:out.sharedMessageKeys.map(k=>hex(proto.MessageKey.encode(k).finish()))}
 }catch(e){result=err(e)}
 await new Promise(r=>setTimeout(r,20));await tick()
 for(const f of h.ends)f()
 const uploads=[]
 for(const u of h.uploads)uploads.push({path:u.path,plaintext:await opened(u.body,Buffer.alloc(32,7))})
 return {name,jid:extra.jid??G,receivers,messages,options,rosters:extra.rosters??null,cached:extra.cached??null,unencryptable:extra.unencryptable??[],ackErrors:extra.ackErrors??[],devices:extra.devices??null,upload:extra.upload??null,lookups:h.lookups,result,uploads,stanzas:h.sent.filter(n=>n.tag==='message').map(record)}
}
const text=(id,t,extra={})=>({key:{remoteJid:G,fromMe:false,id,participant:OLD},message:{conversation:`msg ${id}`},messageTimestamp:t,...extra})
const history=[
 {...text('OLD1',NOW-600),userReceipt:[{userJid:OLD,readTimestamp:NOW}]},
 {key:{remoteJid:G,fromMe:true,id:'OLD2'},message:{conversation:'second'},messageTimestamp:NOW-300,status:2},
]
const pinned={key:{remoteJid:G,fromMe:false,id:'PINNED',participant:OLD},message:{conversation:'rules'},messageTimestamp:NOW-60*DAY}
const comment=(id,parent,extra={})=>({key:{remoteJid:G,fromMe:false,id,participant:OLD},message:{conversation:id},messageTimestamp:NOW-200,commentMetadata:{commentParentKey:parent},...extra})
const poll={key:{remoteJid:G,fromMe:true,id:'POLL'},message:{pollCreationMessage:{name:'q',options:[{optionName:'a'}]}},messageTimestamp:NOW-100}
const option={key:{remoteJid:G,fromMe:false,id:'OPT',participant:OLD},messageTimestamp:NOW-50,message:{messageContextInfo:{messageAssociation:{associationType:20,parentMessageKey:{remoteJid:G,fromMe:true,id:'POLL'}}}},pollAddOption:{pollCreationMessageKey:{remoteJid:G,fromMe:true,id:'POLL'},addOption:{optionName:'Friday'}}}
cases=[
 await run('upstream_bundle_then_notice',[NEW_PN],history),
 await run('receiver_by_lid',[NEW],history),
 await run('two_receivers_deduplicated',[NEW,NEW_PN,OLD],history),
 await run('upstream_pin_comments_theme',[NEW],history,{sendNotice:false,pinnedMessages:[pinned],commentMessages:[comment('COMMENT',{id:'OLD1'}),comment('ORPHAN',{id:'NOT_SHARED'})],themeMessage:{key:{remoteJid:G,fromMe:true,id:'THEME'},messageTimestamp:NOW-900}}),
 await run('upstream_comment_on_pin_window_capped',[NEW],[...history,{...history[0],key:{...history[0].key,id:'OLD31'},messageTimestamp:NOW-31*DAY}],{sendNotice:false,timeLimitSeconds:60*DAY,pinnedMessages:[pinned],commentMessages:[comment('ON_PIN',{id:'PINNED',fromMe:false,participant:OLD})]}),
 await run('upstream_receiver_left',[NEW,OLD],history,{sendNotice:false},{rosters:[roster,without(roster,NEW)]}),
 await run('upstream_cached_but_live_roster',[NEW],history,{sendNotice:false},{cached:roster,rosters:[without(roster,NEW)]}),
 await run('upstream_stale_cache_reads_live',[NEW],history,{sendNotice:false},{cached:without(roster,NEW)}),
 await run('upstream_expired_comment',[NEW],history,{sendNotice:false,commentMessages:[comment('EXPIRED',{id:'OLD1'},{messageTimestamp:NOW-2*DAY,ephemeralDuration:DAY}),comment('KEPT',{id:'OLD1'},{messageTimestamp:NOW-2*DAY})]}),
 await run('upstream_comment_author',[NEW],history,{sendNotice:false,commentMessages:[comment('ID_ONLY',{id:'OLD1'}),comment('RIGHT',{id:'OLD1',fromMe:false,participant:OLD}),comment('WRONG',{id:'OLD1',fromMe:false,participant:'99999@lid'})]}),
 await run('upstream_too_many_records',[NEW],history,{sendNotice:false,commentMessages:Array.from({length:5000},(_,i)=>({key:{remoteJid:G,fromMe:false,id:`C${i}`,participant:OLD},messageTimestamp:NOW-200,commentMetadata:{commentParentKey:{id:'OLD1'}}}))}),
 await run('upstream_no_direct_path',[NEW],history,{sendNotice:false},{upload:{url:'https://x'}}),
 await run('empty_direct_path',[NEW],history,{sendNotice:false},{upload:{url:'https://x',direct_path:''}}),
 await run('upstream_time_limit_null',[NEW],history,{timeLimitSeconds:null}),
 await run('time_limit_negative',[NEW],history,{timeLimitSeconds:-5}),
 await run('time_limit_zero',[NEW],history,{timeLimitSeconds:0}),
 await run('upstream_theme_other_chat',[NEW],history,{sendNotice:false,themeMessage:{key:{remoteJid:'999@g.us',fromMe:true,id:'THEME'},messageTimestamp:NOW-900}}),
 await run('upstream_bundle_rejected',[NEW],history,{},{ackErrors:['479']}),
 await run('notice_rejected',[NEW],history,{},{ackErrors:[undefined,'479']}),
 await run('upstream_own_devices_unencryptable',[NEW],history,{sendNotice:false},{unencryptable:['987654@lid']}),
 await run('me_as_receiver_own_devices_unencryptable',[NEW,'987654@lid'],history,{sendNotice:false},{unencryptable:['987654@lid']}),
 await run('only_me_as_receiver',['987654@lid'],history,{sendNotice:false}),
 await run('upstream_receiver_without_devices',[NEW],history,{sendNotice:false},{devices:{[NEW]:[]}}),
 await run('receiver_unencryptable',[NEW],history,{sendNotice:false},{unencryptable:['92222@lid','92222:2@lid']}),
 await run('one_receiver_device_unencryptable',[NEW],history,{sendNotice:false},{unencryptable:['92222:2@lid']}),
 await run('upstream_not_a_participant',['77777@lid'],history,{sendNotice:false}),
 await run('upstream_nothing_shareable',[NEW],[{...history[0],messageTimestamp:NOW-40*DAY}]),
 await run('not_a_group',[NEW],history,{},{jid:'92222@lid'}),
 await run('no_receivers',[],history),
 await run('poll_add_options',[NEW],[...history,poll],{sendNotice:false,pollAddOptionMessages:[option]}),
 await run('limit_one',[NEW],history,{limit:1}),
 await run('pn_group',['94444@s.whatsapp.net'],history,{sendNotice:false},{rosters:[{id:G,addressingMode:'pn',participants:[{id:'123456789@s.whatsapp.net'},{id:'94444@s.whatsapp.net'}]}],devices:{'123456789@s.whatsapp.net':[0,7]}}),
 await run('ephemeral_group',[NEW],history,{},{rosters:[{...roster,ephemeralDuration:86400}]}),
 await run('media_and_view_once',[NEW],[...history,text('IMG',NOW-20,{message:{imageMessage:{mimetype:'image/jpeg',caption:'c'}}}),text('VO',NOW-10,{message:{viewOnceMessage:{message:{imageMessage:{mimetype:'image/jpeg'}}}}})],{sendNotice:false}),
]
}finally{await rm(temp,{recursive:true,force:true})}
const out={now:NOW_MS,me:ME,meLid:ME_LID,group:G,world:{devices:{'987654@lid':[0,7],[NEW]:[0,2],[OLD]:[0],'94444@s.whatsapp.net':[0]},roster},upload:UPLOAD,cases}
await writeFile('tests/fixtures/group_history_socket.json',JSON.stringify(out,(k,v)=>v instanceof Uint8Array?hex(v):v,1)+'\n')
console.log('wrote tests/fixtures/group_history_socket.json',cases.length,'cases',cases.map(c=>c.name+':'+(c.result.ok?'ok':c.result.status)).join(' '))
