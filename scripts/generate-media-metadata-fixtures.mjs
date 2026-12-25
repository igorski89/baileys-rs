// Run upstream's audio duration and type, video metadata and animated WebP readers (7.2.1, #3083, #3085, #3095;
// 7.3.0's readers since row 21 of UPSTREAM_7.3.0_TRIAGE.md)
// on files built with its own test helpers, and on truncated and random bytes.
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys'),temp=await mkdtemp(join(tmpdir(),'baileys-media-metadata-')),hex=b=>Buffer.from(b).toString('hex')
try {
  const load=async(name,source)=>{await writeFile(join(temp,name),source);return import(pathToFileURL(join(temp,name)))},read=path=>readFile(join(upstream,path),'utf8')
  // Parameter properties are not type-only syntax.
  const reader=(await read('src/Utils/audio-duration.ts')).replace('constructor(private readonly source: ByteSource) {}','constructor(source) {this.source = source}').replace('private window: Buffer','source;private window: Buffer')
  await load('audio-duration.mjs',stripTypeScriptTypes(reader))
  const upstreamMedia=await readFile(join(upstream,'src/Utils/messages-media.ts'),'utf8').then(s=>s.includes('export async function getVideoMetadata')?s:readFile(join(upstream,'src/Utils/messages-media-730.ts'),'utf8'))
  const slice=(from,to)=>{const i=upstreamMedia.indexOf(from),j=upstreamMedia.indexOf(to,i);if(i<0||j<0)throw Error('upstream slice not found: '+from);return upstreamMedia.slice(i,j)}
  const media=await load('media.mjs',`import {promises as fs,createReadStream} from 'node:fs';import {bufferSource,fileSource,newMp4BoxBudget,readAudioDuration,readAudioMimetype,readMp4BoxData,readMp4Boxes,readMp4TimedHeader,readMp4TrackDuration} from './audio-duration.mjs';`+stripTypeScriptTypes(slice('/** WebP header bytes','export const extractImageThumb')+slice('/** a stream longer than this','/**\n  referenced from')+slice('/**\n * Reads the duration & display size','const MAX_MEDIA_REDIRECTS')))
  const a=await load('audio.mjs',stripTypeScriptTypes(await read('src/__tests__/TestUtils/audio.ts'))),m=await load('mp4.mjs',stripTypeScriptTypes(await read('src/__tests__/TestUtils/mp4.ts')))
  const join2=(...parts)=>Buffer.concat(parts),repeat=(count,make)=>Buffer.concat(Array.from({length:count},make)),path=join(temp,'input')
  const m4a=(...children)=>join2(m.ftyp(),m.mp4Box('mdat',Buffer.alloc(64)),m.mp4Box('moov',...children)),box=m.mp4Box
  const skeleton=()=>a.oggPage({payload:Buffer.from('fishead\0'),granule:0,serial:9,headerType:0x02})
  const hybrid=(start,edits,before=Buffer.alloc(0))=>join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:2000}),m.soundTrak({media:m.mdhd({timescale:48000,duration:96000}),edits}),box('mvex',m.trex(1,1024))),before,m.moof({defaultDuration:48000,count:3,start}))
  const rf64=withDs64=>{const ds64=Buffer.alloc(28);ds64.writeBigUInt64LE(8000n,8);const f=a.wavFile(...(withDs64?[a.riffChunk('ds64',ds64)]:[]),a.wavFmt({sampleRate:8000}),a.riffChunk('data',Buffer.alloc(8000),0xffffffff),a.riffChunk('LIST',Buffer.alloc(4000)));f.write('RF64',0,'latin1');return f}
  const audio={
    opus:a.oggFile(a.opusHead(312),312+48000*7.5),vorbis:a.oggFile(a.vorbisIdentification(44100),44100*3),'ogg flac':a.oggFile(a.oggFlacHead(16000),16000*2.25),
    'last page without a packet end':join2(a.oggFile(a.opusHead(0),48000*4),a.oggPage({payload:Buffer.alloc(100),granule:-1,sequence:3})),
    'other stream and bad checksum':join2(a.oggFile(a.opusHead(0),48000*4),a.oggPage({payload:Buffer.alloc(100),granule:48000*99,serial:0x9999}),a.oggPage({payload:Buffer.alloc(100),granule:48000*99,sequence:3,badCrc:true})),
    'cut in the last page':a.oggFile(a.opusHead(0),48000*6).subarray(0,-50),speex:a.oggFile(Buffer.from('Speex   '),48000),'zero vorbis rate':a.oggFile(a.vorbisIdentification(0),48000),'granule below the pre-skip':a.oggFile(a.opusHead(3840),1000),
    'no granule at all':join2(a.oggPage({payload:a.opusHead(0),granule:-1,headerType:2}),a.oggPage({payload:Buffer.alloc(100),granule:-1,sequence:1})),
    'granule past 2^53':a.oggFile(a.opusHead(0),Number.MAX_SAFE_INTEGER+1),'bad first checksum':a.oggPage({payload:a.opusHead(0),granule:48000,badCrc:true}),
    'fake page headers':(()=>{const fake=Buffer.alloc(27+255,0xff);fake.write('OggS',0,'latin1');fake[4]=0;fake[26]=255;return join2(a.oggFile(a.opusHead(0),48000),repeat(70,()=>fake))})(),
    'edit list':m4a(m.mvhd({timescale:1000,duration:7321}),m.soundTrak({media:m.mdhd({timescale:48000,duration:351408}),edits:m.elst([[7300,1024]])})),
    'edit list v1':m4a(m.mvhd({timescale:1000,duration:7321}),m.soundTrak({media:m.mdhd({timescale:48000,duration:351408}),edits:m.elst([[200,-1],[7000,1024]],{version:1})})),
    'edit list of nothing':m4a(m.mvhd({timescale:1000,duration:7321}),m.soundTrak({media:m.mdhd({timescale:48000,duration:96000}),edits:m.elst([[0,0]])})),
    'edit list without a movie duration':m4a(m.mvhd({timescale:1000,duration:0}),m.soundTrak({media:m.mdhd({timescale:48000,duration:96000}),edits:m.elst([[7300,0]])})),
    'absurd edit list':m4a(m.mvhd({timescale:1000,duration:9000}),m.soundTrak({media:m.mdhd({timescale:1000,duration:3000}),edits:m.elst([[100,0]],{count:0xffffffff})})),
    'unknown edit list version':m4a(m.mvhd({timescale:1000,duration:9000}),m.soundTrak({media:m.mdhd({timescale:1000,duration:3000}),edits:m.elst([[100,0]],{version:2})})),
    'media header':m4a(m.mvhd({timescale:1000,duration:9000}),m.soundTrak({media:m.mdhd({timescale:44100,duration:88200})})),'movie header':m4a(m.mvhd({timescale:600,duration:1500}),m.soundTrak({})),'movie header v1':m4a(m.mvhd({timescale:600,duration:1500,version:1})),'movie header v2':m4a(m.mvhd({timescale:600,duration:1500,version:2})),
    'unknown duration':m4a(m.mvhd({timescale:600,duration:0xffffffff})),'zero timescale':m4a(m.mvhd({timescale:0,duration:5000})),
    'sound after video':m4a(m.mvhd({timescale:1000,duration:10000}),m.trak(m.tkhd({width:640,height:480}),'vide'),m.soundTrak({trackId:2,media:m.mdhd({timescale:1000,duration:9500,version:1})})),
    'fragmented with a length':m4a(m.mvhd({timescale:1000,duration:0}),m.soundTrak({media:m.mdhd({timescale:48000,duration:0})}),box('mvex',m.mehd(4200),m.trex(1,1024))),
    fragmented:join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:0}),m.soundTrak({media:m.mdhd({timescale:48000,duration:0})}),box('mvex',m.trex(1,1024))),m.moof({durations:[1024,1024,960]}),box('mdat',Buffer.alloc(64)),m.moof({defaultDuration:2048,count:10}),m.moof({count:20}),m.moof({trackId:7,defaultDuration:48000,count:100})),
    'fragment without a default':join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:0}),m.soundTrak({media:m.mdhd({timescale:48000,duration:0})})),m.moof({count:20})),
    'trun past its box':join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:0}),m.soundTrak({media:m.mdhd({timescale:48000,duration:0})})),m.moof({durations:[1024],declaredCount:0xffffffff})),
    'large box':join2(m.ftyp(),m.mp4LargeBox('moov',m.mvhd({timescale:1000,duration:5000}))),'box past the end':(()=>{const huge=m.mp4LargeBox('moov',m.mvhd({timescale:1000,duration:5000}));huge.writeBigUInt64BE(0x7fffffffffffffffn,8);return join2(m.ftyp(),huge)})(),
    'box to the end':(()=>{const open=box('moov',m.mvhd({timescale:1000,duration:5000}));open.writeUInt32BE(0,0);return join2(m.ftyp(),open)})(),
    xing:join2(a.mp3XingFrame(300),repeat(3,()=>a.mp3Frame())),'info after id3':join2(a.id3v2(300),a.mp3XingFrame(100,'Info'),a.mp3Frame(),a.mp3Frame()),vbri:join2(a.mp3VbriFrame(250),a.mp3Frame(),a.mp3Frame()),
    'constant bitrate with tags':join2(a.id3v2(200),repeat(6,()=>a.mp3Frame()),Buffer.from('TAG'),Buffer.alloc(125)),'junk after id3':join2(a.id3v2(100),Buffer.alloc(33,0xff),a.mp3XingFrame(50),a.mp3Frame()),'free bitrate':repeat(3,()=>a.mp3Frame({bitrateIndex:0})),'lone frame sync':join2(a.mp3Frame(),Buffer.alloc(500,0x11)),
    'id3 past the end':(()=>{const tag=a.id3v2(0);tag.fill(0x7f,6,10);return join2(tag,a.mp3Frame())})(),'id3 with a footer':(()=>{const tag=a.id3v2(20);tag[5]=0x10;return join2(tag,Buffer.alloc(10),a.mp3XingFrame(50),a.mp3Frame())})(),'five id3 tags':join2(...Array.from({length:5},()=>a.id3v2(10)),a.mp3XingFrame(50),a.mp3Frame()),
    // Two headers of one kind, the second where the first frame ends: any other distance reads as no MP3.
    ...Object.fromEntries((await Promise.all([[0xfb,0x90,0],[0xfd,0x90,0],[0xff,0x90,0],[0xf3,0x90,0],[0xf5,0x94,0],[0xf7,0x98,0],[0xe3,0x92,0xc0],[0xe5,0x90,0xc0],[0xeb,0x90,0],[0xfb,0x9c,0],[0xfb,0xf0,0],[0xfb,0x92,0xc0],[0xf9,0x90,0]].map(async header=>{for(let n=24;n<3000;n++){const data=Buffer.alloc(n+3000);data.set([0xff,...header]);data.set([0xff,...header],n);if(await media.getAudioDuration(data)!==undefined)return [`mp3 header ${header}`,data]}return [`mp3 header ${header}`,Buffer.from([0xff,...header,0,0])]}))).map(([name,data])=>[name,data])),
    adts:join2(repeat(8,()=>a.adtsFrame()),a.adtsFrame({blocks:4})),'adts after id3':join2(a.id3v2(64),repeat(5,()=>a.adtsFrame({sampleRateIndex:3}))),'adts of length 0':join2(repeat(5,()=>a.adtsFrame()),a.adtsFrame({declaredLength:0}),a.adtsFrame()),'adts cut short':repeat(5,()=>a.adtsFrame()).subarray(0,-1),'adts rate 13':repeat(3,()=>a.adtsFrame({sampleRateIndex:13})),'adts rate change':join2(repeat(3,()=>a.adtsFrame()),a.adtsFrame({sampleRateIndex:3})),
    wav:a.wavFile(a.wavFmt({}),a.riffChunk('LIST',Buffer.alloc(31)),a.riffChunk('data',Buffer.alloc(2400))),'wav of unknown size':a.wavFile(a.wavFmt({}),a.riffChunk('data',Buffer.alloc(800),0xffffffff)),'wav of size 0':a.wavFile(a.wavFmt({}),a.riffChunk('data',Buffer.alloc(800),0)),'wav cut short':a.wavFile(a.wavFmt({}),a.riffChunk('data',Buffer.alloc(800),8000)),
    'wav byte rate 0':(()=>{const fmt=a.wavFmt({});fmt.writeUInt32LE(0,16);return a.wavFile(fmt,a.riffChunk('data',Buffer.alloc(800)))})(),'wav without fmt':a.wavFile(a.riffChunk('data',Buffer.alloc(800))),
    'amr nb':a.amrNbFile(25),'amr wb':a.amrWbFile(10),'amr silence':join2(a.amrNbFile(5),a.amrFrame(8,6),a.amrFrame(15,1),a.amrFrame(15,1)),'amr then junk':join2(a.amrNbFile(5),Buffer.alloc(64,0xff)),'amr without frames':Buffer.from('#!AMR\n'),
    flac:a.flacFile(44100,44100*61),'long flac':a.flacFile(44100,0x300000000),'flac of unknown length':a.flacFile(44100,0),'flac after id3':join2(a.id3v2(10),a.flacFile(8000,12000)),pdf:Buffer.from('%PDF-1.7 not audio at all'),empty:Buffer.alloc(0),
    // 7.3.0 (row 21): Speex, Ogg after a Skeleton stream, RF64, fragments after ordinary samples, MP3 frames counted
    'speex 16k':a.oggFile(a.speexHead(16000),16000*3),'speex rate 0':a.oggFile(a.speexHead(0),16000),'speex too short':a.oggFile(Buffer.from('Speex   '),48000),
    skeleton:join2(skeleton(),a.oggFile(a.opusHead(312),48312)),'vorbis after skeleton':join2(skeleton(),a.oggFile(a.vorbisIdentification(44100),44100*2)),
    'stream header past the first pages':join2(skeleton(),a.oggPage({payload:Buffer.alloc(8),granule:1,serial:9,sequence:1}),a.oggFile(a.opusHead(0),48000)),
    'first page not a stream start':join2(a.oggPage({payload:a.opusHead(0),granule:0}),a.oggPage({payload:Buffer.alloc(100),granule:48000*2,sequence:1})),
    'seventeen skeletons':join2(...Array.from({length:17},(_,i)=>a.oggPage({payload:Buffer.from('fishead\0'),granule:0,serial:100+i,headerType:2})),a.oggFile(a.opusHead(0),48000)),
    'hybrid with a start':hybrid(96000),'hybrid without a start':hybrid(undefined),'hybrid starting at 0':hybrid(0),'hybrid after an empty fragment':hybrid(0,undefined,m.moof({count:0})),
    'hybrid edit list into the fragments':hybrid(96000,m.elst([[4000,48000]])),'hybrid short edit list':hybrid(96000,m.elst([[1900,1024]])),
    'hybrid with a later earlier fragment':join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:2000}),m.soundTrak({media:m.mdhd({timescale:48000,duration:96000})}),box('mvex',m.trex(1,1024))),m.moof({defaultDuration:48000,count:3,start:96000}),m.moof({defaultDuration:48000,count:1,start:0})),'hybrid of another track':join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:2000}),m.soundTrak({media:m.mdhd({timescale:48000,duration:96000})}),box('mvex',m.trex(1,1024))),m.moof({trackId:5,defaultDuration:48000,count:3,start:96000})),
'hybrid start past 32 bits':hybrid(2**33),
    rf64:rf64(true),'rf64 without ds64':rf64(false),'rf64 ds64 too short':(()=>{const f=a.wavFile(a.riffChunk('ds64',Buffer.alloc(4)),a.wavFmt({sampleRate:8000}),a.riffChunk('data',Buffer.alloc(8000),0xffffffff));f.write('RF64',0,'latin1');return f})(),
    'variable bitrate':join2(repeat(2,()=>a.mp3Frame({bitrateIndex:1}).subarray(0,104)),repeat(98,()=>a.mp3Frame())),'counted frames with tags':join2(a.id3v2(500),repeat(100,()=>a.mp3Frame()),Buffer.from('TAG'),Buffer.alloc(125)),
    'mp3 cut mid frame':join2(repeat(20,()=>a.mp3Frame()),a.mp3Frame().subarray(0,200)),'mp3 then junk':join2(repeat(20,()=>a.mp3Frame()),Buffer.alloc(3000,0x11)),
    'mp3 rate change':join2(repeat(10,()=>a.mp3Frame()),(()=>{const f=a.mp3Frame();f[2]=(f[2]&0xf3)|0x04;return repeat(10,()=>f)})()),
    'id3 then no frame':join2(a.id3v2(50),Buffer.alloc(500,0x11)),'mp3 with id3':join2(a.id3v2(50),repeat(3,()=>a.mp3Frame())),
    'amr wb mimetype':a.amrWbFile(3),'m4a for its type':join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:1000}),m.soundTrak({})))
  }
  const value=v=>v===undefined?null:v,durations=[]
  for(const [name,input] of Object.entries(audio)) {
    await writeFile(path,input)
    // Every cut of the small files: a parser must agree on broken input too.
    const cuts=input.length<=1200?await Promise.all(Array.from({length:Math.ceil(input.length/13)},(_,i)=>media.getAudioDuration(input.subarray(0,i*13)).then(value))):undefined
    durations.push({name,input:hex(input),expected:value(await media.getAudioDuration(path)),mimetype:value(await media.getAudioMimetype(path)),...(cuts?{cuts}:{})})
  }
  let seed=42;const random=length=>Buffer.from(Array.from({length},()=>(seed=(seed*1103515245+12345)&0x7fffffff)&0xff))
  const heads=[Buffer.alloc(0),Buffer.from('OggS\0'),Buffer.from('RIFF....WAVE'),Buffer.from('#!AMR\n'),Buffer.from('ID3\x03\0\0\0\0\0\x05'),Buffer.from([0xff,0xfb,0x90,0]),Buffer.from([0xff,0xf1,0x50]),Buffer.from('fLaC\0')]
  for(let i=0;i<160;i++){const input=join2(heads[i%heads.length],random(1+i*37%400));await writeFile(path,input);durations.push({name:'random '+i,input:hex(input),expected:value(await media.getAudioDuration(input)),mimetype:value(await media.getAudioMimetype(path))})}
  const fragVideo=(movieDuration,fragments,media=m.mdhd({timescale:30000,duration:0}))=>{const header=m.tkhd({width:640,height:360});header.writeUInt32BE(1,8+12);return join2(m.ftyp(),box('moov',m.mvhd({timescale:1000,duration:movieDuration}),m.trak(header,'vide',media),box('mvex',m.trex(1,1000))),...fragments)}
  const video={
    plain:m4a(m.mvhd({timescale:1000,duration:5200}),m.trak(m.tkhd({width:640,height:360}),'vide')),'v1 headers':m4a(m.mvhd({timescale:1000,duration:5200,version:1}),m.trak(m.tkhd({width:640,height:360,version:1}),'vide')),
    rotated:m4a(m.mvhd({timescale:600,duration:600}),m.trak(m.tkhd({width:1920,height:1080,matrix:m.ROTATE_90_MATRIX}),'vide')),'sound first':m4a(m.mvhd({timescale:1000,duration:1}),m.trak(m.tkhd({width:1,height:1}),'soun'),m.trak(m.tkhd({width:320,height:240}),'vide')),
    'size only':m4a(m.mvhd({timescale:1000,duration:0}),m.trak(m.tkhd({width:640,height:360}),'vide')),'duration only':m4a(m.mvhd({timescale:1000,duration:1001})),neither:m4a(m.mvhd({timescale:0,duration:5})),'zero size, then a size':m4a(m.mvhd({timescale:1000,duration:0}),m.trak(m.tkhd({width:0,height:360}),'vide'),m.trak(m.tkhd({width:64,height:48}),'vide')),
    'unknown versions':m4a(m.mvhd({timescale:1000,duration:5000,version:2}),m.trak(m.tkhd({width:640,height:360,version:2}),'vide')),'unknown duration':m4a(m.mvhd({timescale:1000,duration:0xffffffff}),m.trak(m.tkhd({width:640,height:360}),'vide')),'too long':m4a(m.mvhd({timescale:1,duration:0x200000000,version:1})),
    'fractional size':(()=>{const t=m.tkhd({width:0,height:0});t.writeUInt32BE(0x00408000,8+76);t.writeUInt32BE(0x00307fff,8+80);return m4a(m.mvhd({timescale:1000,duration:0}),m.trak(t,'vide'))})(),
    'moov after a large mdat':join2(m.ftyp(),m.mp4LargeBox('mdat',Buffer.alloc(300)),box('moov',m.mvhd({timescale:1000,duration:2000}))),'no moov':m.ftyp(),webm:Buffer.from('1a45dfa3010000','hex'),
    // 7.3.0 (row 21): a fragmented video's duration comes from its fragments
    fragmented:fragVideo(0,[m.moof({count:30}),box('mdat',Buffer.alloc(64)),m.moof({count:12})]),'fragmented with a movie duration':fragVideo(5000,[m.moof({count:30})]),
    'hybrid video':fragVideo(0,[m.moof({defaultDuration:30000,count:2,start:60000})],m.mdhd({timescale:30000,duration:60000})),'fragmented without fragments':fragVideo(3000,[]),
    'fragmented far too long':fragVideo(4000,[m.moof({defaultDuration:0xffffffff,count:0xffffff})],m.mdhd({timescale:1,duration:0}))
  }
  const videos=[],metadata=async input=>{await writeFile(path,input);const v=await media.getVideoMetadata(path);return v?{seconds:value(v.seconds),width:value(v.width),height:value(v.height)}:null}
  for(const [name,input] of Object.entries(video)){const cuts=[];for(let i=0;i<input.length;i+=13)cuts.push(await metadata(input.subarray(0,i)));videos.push({name,input:hex(input),expected:await metadata(input),cuts})}
  const webp=(flags,first='VP8X',riff='RIFF',type='WEBP')=>join2(Buffer.from(riff),Buffer.alloc(4),Buffer.from(type+first),Buffer.alloc(4),Buffer.from([flags,0,0]))
  const stickers=[webp(2),webp(0x12),webp(0),webp(0x10),webp(2,'VP8L'),webp(2,'VP8 '),webp(2,'VP8X','RIFX'),webp(2,'VP8X','RIFF','WAVE'),webp(2).subarray(0,20),webp(2).subarray(0,21),Buffer.alloc(0)].map(input=>({input:hex(input),expected:media.isAnimatedWebp(input)}))
  await writeFile('tests/fixtures/media_metadata.json',JSON.stringify({durations,videos,stickers},null,1)+'\n')
  console.log(`Generated ${durations.length} durations, ${videos.length} videos and ${stickers.length} stickers`)
}finally{await rm(temp,{recursive:true,force:true})}
