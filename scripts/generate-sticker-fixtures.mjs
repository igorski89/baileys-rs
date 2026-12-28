// Stickers with sound (upstream #3105) and sticker packs (#3180, with
// 82fc7b46e8) as upstream 7.3.1 sends them (roadmap track 11), from a built,
// runnable upstream 7.3.1 checkout (`pnpm install && pnpm build`).
// crypto.randomBytes gives 0x07 bytes (media keys and message secrets),
// crypto.randomUUID a fixed ID and Date.now a fixed time, so every run writes
// the same file.
//   sends: makeMessagesRecvSocket's sendMessage with the newsletter socket
//          underneath stubbed as in generate-hd-album-poll-fixtures.mjs
//          (track 9), plus refreshMediaConn and a mocked fetch for uploads.
//          Sticker packs run without an image library (Utils/media-image.js
//          stubbed for sticker-pack.js only): WebP stickers are zipped as
//          they are, a PNG cover becomes the tray icon unchanged and no
//          preview is made, so the ZIP is the same bytes on both sides. What
//          sharp does instead is tested by hand in the Rust test. Uploads
//          run in parallel, so they are written sorted by URL.
//   node scripts/generate-sticker-fixtures.mjs <upstream 7.3.1 checkout>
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
const PACK_UUID='0b1e7f4c-2d3a-4e5f-8a9b-0c1d2e3f4a5b'
const RealDate=Date
globalThis.Date=class extends RealDate{constructor(...a){super(...(a.length?a:[NOW]))}static now(){return NOW}}
crypto.randomBytes=n=>Buffer.alloc(n,7);crypto.randomUUID=()=>PACK_UUID;syncBuiltinESMExports()
const {proto}=await import(pathToFileURL(resolve(root,'packages/baileys/node_modules/protococktail/index.js')).href)
const {unpadRandomMax16}=await import(lib('Utils/generics.js'))
const hex=b=>Buffer.from(b).toString('hex')
const M=m=>hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
const E=m=>hex(proto.Message.encode(m).finish())
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const err=e=>({ok:false,status:e?.output?.statusCode??null,error:e.message})
const G='120363000000000001@g.us',C='800@lid',CH='1234567890@newsletter',STATUS='status@broadcast'
const ME='123456789:7@s.whatsapp.net',ME_LID='987654:7@lid'
const UPLOAD={url:'https://mmg.whatsapp.net/test-media',direct_path:'/test-media',handle:'upload-handle'}

// ---- audio files, as upstream's __tests__/TestUtils/audio.ts builds them
const OGG_CRC_TABLE=Array.from({length:256},(_,i)=>{let v=i<<24;for(let b=0;b<8;b++)v=v&0x80000000?(v<<1)^0x04c11db7:v<<1;return v>>>0})
const oggCrc=d=>{let c=0;for(const x of d)c=((c<<8)^OGG_CRC_TABLE[((c>>>24)^x)&0xff])>>>0;return c}
const oggPage=({payload,granule,serial=0x1234,sequence=0,headerType=0})=>{
 const lacing=[];let left=payload.length
 while(left>=255&&lacing.length<254){lacing.push(255);left-=255}
 lacing.push(Math.min(left,255))
 const header=Buffer.alloc(27+lacing.length)
 header.write('OggS',0,'latin1');header[5]=headerType;header.writeBigInt64LE(BigInt(granule),6)
 header.writeUInt32LE(serial,14);header.writeUInt32LE(sequence,18);header[26]=lacing.length
 lacing.forEach((v,i)=>header[27+i]=v)
 const page=Buffer.concat([header,payload.subarray(0,lacing.reduce((s,v)=>s+v,0))])
 page.writeUInt32LE(oggCrc(page)>>>0,22);return page}
const opusHead=preSkip=>{const d=Buffer.alloc(19);d.write('OpusHead',0,'latin1');d[8]=1;d[9]=1;d.writeUInt16LE(preSkip,10);d.writeUInt32LE(48000,12);return d}
const vorbisHead=rate=>{const d=Buffer.alloc(30);d.write('\x01vorbis',0,'latin1');d[11]=2;d.writeUInt32LE(rate,12);return d}
const oggFile=(head,lastGranule)=>Buffer.concat([
 oggPage({payload:head,granule:0,headerType:0x02}),
 oggPage({payload:Buffer.alloc(300,1),granule:Math.floor(lastGranule/2),sequence:1}),
 oggPage({payload:Buffer.alloc(200,2),granule:lastGranule,sequence:2,headerType:0x04})])
const opus=seconds=>oggFile(opusHead(0),Math.round(48000*seconds))
// An MP4 audio file: ftyp, then moov with mvhd and one sound track (tkhd, mdia: mdhd, hdlr "soun").
const box=(type,...parts)=>{const body=Buffer.concat(parts);const h=Buffer.alloc(8);h.writeUInt32BE(8+body.length,0);h.write(type,4,'latin1');return Buffer.concat([h,body])}
const full=(type,body)=>box(type,Buffer.alloc(4),body)
const mp4=(timescale,duration)=>{
 const mvhd=Buffer.alloc(96);mvhd.writeUInt32BE(timescale,8);mvhd.writeUInt32BE(duration,12)
 const tkhd=Buffer.alloc(80);tkhd.writeUInt32BE(1,8);tkhd.writeUInt32BE(duration,16)
 const mdhd=Buffer.alloc(20);mdhd.writeUInt32BE(timescale,8);mdhd.writeUInt32BE(duration,12)
 const hdlr=Buffer.alloc(21);hdlr.write('soun',4,'latin1')
 return Buffer.concat([box('ftyp',Buffer.from('M4A \0\0\0\0M4A isom','latin1')),box('moov',full('mvhd',mvhd),box('trak',full('tkhd',tkhd),box('mdia',full('mdhd',mdhd),full('hdlr',hdlr))))])}

// ---- images: the tiny lossless WebP of upstream's sound sticker test, and hand-made headers
const WEBP=Buffer.from('RIFF\x1a\0\0\0WEBPVP8L\x0d\0\0\0\x2f\0\0\0\x10\x07\x10\x11\x11\x88\x88\xfe\x07\0','latin1')
const vp8x=(flags,size=30,fill=0)=>{const b=Buffer.alloc(size,fill);b.write('RIFF',0,'latin1');b.writeUInt32LE(size-8,4);b.write('WEBPVP8X',8,'latin1');b.writeUInt32LE(10,16);b[20]=flags;return b}
const simple=(n,size=40)=>{const b=Buffer.alloc(size,n);b.write('RIFF',0,'latin1');b.writeUInt32LE(size-8,4);b.write('WEBPVP8 ',8,'latin1');return b}
const PNG=Buffer.concat([Buffer.from([0x89,0x50,0x4e,0x47,0x0d,0x0a,0x1a,0x0a]),Buffer.from('not decoded without an image library')])

// The sound sticker of upstream's messages.audio-sticker.test.ts
const Z32={type:'Buffer',data:Buffer.alloc(32).toString('base64')}
const SOUND_STICKER={messageContextInfo:{messageSecret:Z32},audioStickerMessage:{message:{stickerMessage:{url:'https://mmg.whatsapp.net/sticker',mimetype:'image/webp',directPath:'/v/sticker',mediaKey:Z32,audioMessage:{url:'https://mmg.whatsapp.net/audio',mimetype:'audio/ogg; codecs=opus',directPath:'/v/audio',mediaKey:Z32,seconds:5}}}}}

// ---- sends
const temp=await mkdtemp(join(tmpdir(),'baileys-stickers-'))
let sends=[]
try{
const stub=join(temp,'newsletter-stub.mjs'),noImages=join(temp,'media-image-stub.mjs')
await writeFile(noImages,`import {Boom} from '@hapi/boom'
export const getImageProcessingLibrary=async()=>{throw new Boom('No image processing library available')}`.replace("'@hapi/boom'",JSON.stringify(pathToFileURL(resolve(root,'packages/baileys/node_modules/@hapi/boom/lib/index.js')).href)))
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
 messageSecretStore:{remember(){},get:async()=>undefined,forget(){}}}}`)
registerHooks({resolve(specifier,context,next){
 if(specifier==='./newsletter.js'&&context.parentURL?.endsWith('/Socket/messages-send.js'))return {url:pathToFileURL(stub).href,shortCircuit:true}
 if(specifier==='./media-image.js'&&context.parentURL?.endsWith('/Utils/sticker-pack.js'))return {url:pathToFileURL(noImages).href,shortCircuit:true}
 return next(specifier,context)}})
const {DEFAULT_CONNECTION_CONFIG}=await import(lib('Defaults/index.js'))
const {makeMessagesRecvSocket}=await import(lib('Socket/messages-recv.js'))
const world={
 devices:{'987654@lid':[0,7,2],'800@lid':[0,1],'801@lid':[0,3],'802@lid':[0]},
 groups:{[G]:{id:G,addressingMode:'lid',participants:[{id:'801@lid'},{id:'802@lid'},{id:'987654@lid'}]}},
}
// Large inputs are written as `{type:'Padded',data,length,fill,tail?}`: data, fill bytes, then tail, length bytes in all.
const padded=v=>{const head=Buffer.from(v.data,'base64'),tail=Buffer.from(v.tail??'','base64');return Buffer.concat([head,Buffer.alloc(v.length-head.length-tail.length,v.fill),tail])}
const revive=v=>Buffer.isBuffer(v)?v:Array.isArray(v)?v.map(revive):v&&typeof v==='object'?(v.type==='Buffer'&&typeof v.data==='string'?Buffer.from(v.data,'base64'):v.type==='Padded'?padded(v):Object.fromEntries(Object.entries(v).map(([k,x])=>[k,revive(x)]))):v
const plain=b=>{const m=proto.Message.decode(unpadRandomMax16(b));if(m.senderKeyDistributionMessage)m.senderKeyDistributionMessage.axolotlSenderKeyDistributionMessage=Buffer.alloc(0);return E(m)}
const shape=n=>{const out={tag:n.tag,attrs:{...n.attrs}}
 if(n.content instanceof Uint8Array)out.bytes=hex(n.content)
 else if(Array.isArray(n.content))out.content=n.content.map(shape)
 return out}
const record=n=>({tag:n.tag,attrs:n.attrs,content:(n.content??[]).filter(c=>c.tag!=='device-identity').map(c=>{
 if(c.tag==='enc'){const {type,...attrs}=c.attrs;return {tag:'enc',attrs:type==='skmsg'?c.attrs:attrs,plaintext:c.content?plain(c.content):null}}
 if(c.tag==='participants')return {tag:'participants',to:c.content.map(t=>{const e=t.content.find(x=>x.tag==='enc');const {type,...attrs}=e.attrs;return {jid:t.attrs.jid,attrs,plaintext:plain(e.content)}})}
 return shape(c)})})
async function send(name,jid,content,options={},upload=UPLOAD){
 const h=globalThis.__send={ends:[],sent:[],uploads:[],groups:world.groups,lids:{}}
 globalThis.Deno={}
 globalThis.fetch=async(url,init)=>{const body=Buffer.from(await new Response(init?.body).arrayBuffer());h.uploads.push({url:String(url).replace(/\?.*/,''),...(body.length>65536?{bodySha256:hex(crypto.createHash('sha256').update(body).digest())}:{body:hex(body)})});return Response.json(upload)}
 const sock=makeMessagesRecvSocket({...DEFAULT_CONNECTION_CONFIG,emitOwnEvents:false,logger:silent})
 for(const [user,ids] of Object.entries(world.devices)){const [u,server]=user.split('@');await sock.userDevicesCache.set(user,ids.map(device=>({user:u,device,server})))}
 let result
 try{const out=await sock.sendMessage(jid,revive(content),revive({messageId:'SEND_'+name,...options}));result={ok:true,message:out?.message?E(out.message):null}}
 catch(e){result=err(e)}
 await new Promise(r=>setTimeout(r,20));await tick()
 for(const f of h.ends)f()
 return {name,jid,content,options,...(upload!==UPLOAD?{upload}:{}),result,uploads:h.uploads.sort((a,b)=>a.url<b.url?-1:a.url>b.url?1:0),stanzas:h.sent.filter(n=>n.tag==='message').map(record)}
}
const B=b=>({type:'Buffer',data:b.toString('base64')})
const own=(chat,id)=>({remoteJid:chat,fromMe:true,id})
const quoted={key:{remoteJid:G,id:'Q',participant:'801@lid'},message:{conversation:'hi'}}
const quotedSound={key:{remoteJid:G,id:'QS',participant:'801@lid'},message:SOUND_STICKER}
const forward={key:{remoteJid:G,id:'F',participant:'801@lid'},message:SOUND_STICKER}
// A pack, and stickers that differ in their bytes
const S=[0,1,2,3].map(n=>B(simple(n+1)))
const pack=(extra={})=>({name:'Colors',publisher:'Baileys',cover:B(PNG),stickers:[{data:S[0]}],...extra})
const P=(head,length,fill=0,tail)=>({type:'Padded',data:head.toString('base64'),length,fill,...(tail?{tail:tail.toString('base64')}:{})})
// A WebP whose RIFF size says `size`; the rest of the file is filler.
const webpOf=(n,size)=>{const b=simple(n);b.writeUInt32LE(size-8,4);return P(b,size,n)}
const bigWebp=()=>webpOf(9,1024*1024+1)
const exactWebp=()=>webpOf(8,1024*1024)
// An Opus file of `total` bytes: filler between its audio pages
const opusSized=(seconds,total)=>{const last=Math.round(48000*seconds);const a=oggPage({payload:opusHead(0),granule:0,headerType:0x02}),b=oggPage({payload:Buffer.alloc(300,1),granule:Math.floor(last/2),sequence:1}),c=oggPage({payload:Buffer.alloc(200,2),granule:last,sequence:2,headerType:0x04});return P(Buffer.concat([a,b]),total,0,c)}
sends=[
 // stickers with sound
 await send('sound_group',G,{sticker:B(WEBP),sound:B(opus(2.5))}),
 await send('sound_1on1',C,{sticker:B(WEBP),sound:B(opus(1))}),
 await send('sound_mp4',G,{sticker:B(WEBP),sound:B(mp4(1000,4200))}),
 await send('sound_exact_30s',G,{sticker:B(WEBP),sound:B(opus(30))}),
 await send('sound_exact_limits',G,{sticker:B(WEBP),sound:opusSized(30,1_000_000)}),
 await send('sound_animated',G,{sticker:B(vp8x(0x12)),sound:B(opus(1))}),
 await send('sound_is_animated_given',G,{sticker:B(WEBP),isAnimated:true,sound:B(opus(1))}),
 await send('sound_mentions_quote',G,{sticker:B(WEBP),sound:B(opus(1)),mentions:['802@lid']},{quoted}),
 await send('sound_context_info',G,{sticker:B(WEBP),sound:B(opus(1)),contextInfo:{mentionedJid:['802@lid']}}),
 await send('sound_mention_all',G,{sticker:B(WEBP),sound:B(opus(1)),mentionAll:true}),
 await send('sound_ephemeral',C,{sticker:B(WEBP),sound:B(opus(1))},{ephemeralExpiration:86400}),
 await send('sound_view_once',G,{sticker:B(WEBP),sound:B(opus(1)),viewOnce:true}),
 await send('sound_edit',G,{sticker:B(WEBP),sound:B(opus(1)),edit:own(G,'E1')}),
 await send('sound_album_child',G,{sticker:B(WEBP),sound:B(opus(1)),albumParentKey:own(G,'ALBUM')}),
 await send('sound_falsy',G,{sticker:B(WEBP),sound:''}),
 await send('sound_null',G,{sticker:B(WEBP),sound:null}),
 await send('sticker_plain',G,{sticker:B(WEBP)}),
 await send('reject_sound_format',G,{sticker:B(WEBP),sound:B(Buffer.from('ID3 not a supported format'))}),
 await send('reject_sound_vorbis',G,{sticker:B(WEBP),sound:B(oggFile(vorbisHead(44100),44100))}),
 await send('reject_sound_31s',G,{sticker:B(WEBP),sound:B(opus(31))}),
 await send('reject_sound_30s_and_a_bit',G,{sticker:B(WEBP),sound:B(opus(30.01))}),
 await send('reject_sound_over_1mb',G,{sticker:B(WEBP),sound:P(opus(1),opus(1).length+1_000_000)}),
 await send('reject_sound_1mb_and_1',G,{sticker:B(WEBP),sound:P(opus(1),1_000_001)}),
 await send('reject_sound_unreadable',G,{sticker:B(WEBP),sound:B(Buffer.from('\0\0\0\x08ftyp','latin1'))}),
 await send('reject_sound_empty',G,{sticker:B(WEBP),sound:B(Buffer.alloc(0))}),
 await send('reject_sound_channel',CH,{sticker:B(WEBP),sound:B(opus(1))}),
 await send('reject_sound_status',STATUS,{sticker:B(WEBP),sound:B(opus(1))},{statusJidList:[C]}),
 await send('reject_sound_meta_ai','867051314767696@bot',{sticker:B(WEBP),sound:B(opus(1))}),
 await send('reject_sound_bot','13135550002@c.us',{sticker:B(WEBP),sound:B(opus(1))}),
 // forwards and quotes of a sound sticker (Rust: Config::sound_sticker_forwards)
 await send('forward_sound_group',G,{forward}),
 await send('forward_sound_status',STATUS,{forward},{statusJidList:[C]}),
 await send('forward_sound_channel',CH,{forward}),
 await send('quote_sound_sticker',G,{text:'x'},{quoted:quotedSound}),
 // sticker packs
 await send('pack_full',G,{stickerPack:pack({description:'Solid colors',packId:'colors-pack',stickers:[{data:S[0],emojis:['🔴'],accessibilityLabel:'red square'},{data:S[1]}]})}),
 await send('pack_1on1_random_id',C,{stickerPack:pack()}),
 await send('pack_animated',G,{stickerPack:pack({stickers:[{data:B(vp8x(0x02))},{data:S[1]},{data:B(vp8x(0x10))}]})}),
 await send('pack_empty_extras',G,{stickerPack:pack({description:'',packId:null,stickers:[{data:S[0],emojis:[],accessibilityLabel:''}]})}),
 await send('pack_four',G,{stickerPack:pack({stickers:S.map(data=>({data,emojis:['😀','😺']}))})}),
 await send('pack_exact_1mb',G,{stickerPack:pack({stickers:[{data:exactWebp()}]})}),
 await send('pack_180_emojis',G,{stickerPack:pack({stickers:[{data:S[0],emojis:Array.from({length:120},()=>'😀')},{data:S[1],emojis:Array.from({length:60},()=>'😺')}]})}),
 await send('pack_id_128',G,{stickerPack:pack({packId:'a'.repeat(128)})}),
 await send('pack_mentions',G,{stickerPack:pack(),mentions:['802@lid']}),
 await send('pack_quoted',G,{stickerPack:pack()},{quoted}),
 await send('pack_ephemeral',C,{stickerPack:pack()},{ephemeralExpiration:86400}),
 await send('pack_status',STATUS,{stickerPack:pack()},{statusJidList:[C]}),
 await send('reject_pack_no_stickers',G,{stickerPack:pack({stickers:[]})}),
 await send('reject_pack_61',G,{stickerPack:pack({stickers:Array.from({length:61},()=>({data:S[0]}))})}),
 await send('reject_pack_181_emojis',G,{stickerPack:pack({stickers:[{data:S[0],emojis:Array.from({length:181},()=>'😀')}]})}),
 await send('reject_pack_no_name',G,{stickerPack:pack({name:' '})}),
 await send('reject_pack_name_missing',G,{stickerPack:{publisher:'P',cover:B(PNG),stickers:[{data:S[0]}]}}),
 await send('reject_pack_no_publisher',G,{stickerPack:pack({publisher:''})}),
 await send('reject_pack_no_cover',G,{stickerPack:{name:'N',publisher:'P',stickers:[{data:S[0]}]}}),
 await send('reject_pack_bad_id',G,{stickerPack:pack({packId:'../x'})}),
 await send('reject_pack_id_129',G,{stickerPack:pack({packId:'a'.repeat(129)})}),
 await send('reject_pack_empty_id',G,{stickerPack:pack({packId:''})}),
 await send('reject_pack_same_sticker',G,{stickerPack:pack({stickers:[{data:S[0]},{data:S[1]},{data:S[0]}]})}),
 await send('reject_pack_sticker_over_1mb',G,{stickerPack:pack({stickers:[{data:S[0]},{data:bigWebp()}]})}),
 await send('reject_pack_not_webp_without_library',G,{stickerPack:pack({stickers:[{data:B(PNG)}]})}),
 await send('reject_pack_cover_not_png_without_library',G,{stickerPack:pack({cover:S[0]})}),
 await send('reject_pack_channel',CH,{stickerPack:pack()}),
 await send('reject_pack_no_direct_path',G,{stickerPack:pack()},{},{url:'https://mmg.whatsapp.net/x',direct_path:''}),
]
sends={world,cases:sends}
}finally{await rm(temp,{recursive:true,force:true})}
const out={now:NOW,packUuid:PACK_UUID,upload:UPLOAD,sends}
await writeFile('tests/fixtures/stickers.json',JSON.stringify(out,(k,v)=>v instanceof Uint8Array?hex(v):v,1)+'\n')
console.log('wrote tests/fixtures/stickers.json')
