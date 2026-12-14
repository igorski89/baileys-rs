// Run upstream's audio duration, video metadata and animated WebP readers (7.2.1, #3083, #3085, #3095)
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
  const upstream722=await readFile(join(upstream,'src/Utils/messages-media.ts'),'utf8').then(s=>s.includes('export async function getVideoMetadata')?s:readFile(join(upstream,'src/Utils/messages-media-722.ts'),'utf8'))
  const slice=(from,to)=>{const i=upstream722.indexOf(from),j=upstream722.indexOf(to,i);if(i<0||j<0)throw Error('upstream slice not found: '+from);return upstream722.slice(i,j)}
  const media=await load('media.mjs',`import {promises as fs,createReadStream} from 'node:fs';import {bufferSource,fileSource,newMp4BoxBudget,readAudioDuration,readMp4BoxData,readMp4Boxes,readMp4TimedHeader} from './audio-duration.mjs';`+stripTypeScriptTypes(slice('/** WebP header bytes','export const extractImageThumb')+slice('/** a stream longer than this','/**\n  referenced from')+slice('/**\n * Reads the duration & display size','const MAX_MEDIA_REDIRECTS')))
  const a=await load('audio.mjs',stripTypeScriptTypes(await read('src/__tests__/TestUtils/audio.ts'))),m=await load('mp4.mjs',stripTypeScriptTypes(await read('src/__tests__/TestUtils/mp4.ts')))
  const join2=(...parts)=>Buffer.concat(parts),repeat=(count,make)=>Buffer.concat(Array.from({length:count},make)),path=join(temp,'input')
  const m4a=(...children)=>join2(m.ftyp(),m.mp4Box('mdat',Buffer.alloc(64)),m.mp4Box('moov',...children)),box=m.mp4Box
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
    flac:a.flacFile(44100,44100*61),'long flac':a.flacFile(44100,0x300000000),'flac of unknown length':a.flacFile(44100,0),'flac after id3':join2(a.id3v2(10),a.flacFile(8000,12000)),pdf:Buffer.from('%PDF-1.7 not audio at all'),empty:Buffer.alloc(0)
  }
  const value=v=>v===undefined?null:v,durations=[]
  for(const [name,input] of Object.entries(audio)) {
    await writeFile(path,input)
    // Every cut of the small files: a parser must agree on broken input too.
    const cuts=input.length<=1200?await Promise.all(Array.from({length:Math.ceil(input.length/13)},(_,i)=>media.getAudioDuration(input.subarray(0,i*13)).then(value))):undefined
    durations.push({name,input:hex(input),expected:value(await media.getAudioDuration(path)),...(cuts?{cuts}:{})})
  }
  let seed=42;const random=length=>Buffer.from(Array.from({length},()=>(seed=(seed*1103515245+12345)&0x7fffffff)&0xff))
  const heads=[Buffer.alloc(0),Buffer.from('OggS\0'),Buffer.from('RIFF....WAVE'),Buffer.from('#!AMR\n'),Buffer.from('ID3\x03\0\0\0\0\0\x05'),Buffer.from([0xff,0xfb,0x90,0]),Buffer.from([0xff,0xf1,0x50]),Buffer.from('fLaC\0')]
  for(let i=0;i<160;i++){const input=join2(heads[i%heads.length],random(1+i*37%400));durations.push({name:'random '+i,input:hex(input),expected:value(await media.getAudioDuration(input))})}
  const video={
    plain:m4a(m.mvhd({timescale:1000,duration:5200}),m.trak(m.tkhd({width:640,height:360}),'vide')),'v1 headers':m4a(m.mvhd({timescale:1000,duration:5200,version:1}),m.trak(m.tkhd({width:640,height:360,version:1}),'vide')),
    rotated:m4a(m.mvhd({timescale:600,duration:600}),m.trak(m.tkhd({width:1920,height:1080,matrix:m.ROTATE_90_MATRIX}),'vide')),'sound first':m4a(m.mvhd({timescale:1000,duration:1}),m.trak(m.tkhd({width:1,height:1}),'soun'),m.trak(m.tkhd({width:320,height:240}),'vide')),
    'size only':m4a(m.mvhd({timescale:1000,duration:0}),m.trak(m.tkhd({width:640,height:360}),'vide')),'duration only':m4a(m.mvhd({timescale:1000,duration:1001})),neither:m4a(m.mvhd({timescale:0,duration:5})),'zero size, then a size':m4a(m.mvhd({timescale:1000,duration:0}),m.trak(m.tkhd({width:0,height:360}),'vide'),m.trak(m.tkhd({width:64,height:48}),'vide')),
    'unknown versions':m4a(m.mvhd({timescale:1000,duration:5000,version:2}),m.trak(m.tkhd({width:640,height:360,version:2}),'vide')),'unknown duration':m4a(m.mvhd({timescale:1000,duration:0xffffffff}),m.trak(m.tkhd({width:640,height:360}),'vide')),'too long':m4a(m.mvhd({timescale:1,duration:0x200000000,version:1})),
    'fractional size':(()=>{const t=m.tkhd({width:0,height:0});t.writeUInt32BE(0x00408000,8+76);t.writeUInt32BE(0x00307fff,8+80);return m4a(m.mvhd({timescale:1000,duration:0}),m.trak(t,'vide'))})(),
    'moov after a large mdat':join2(m.ftyp(),m.mp4LargeBox('mdat',Buffer.alloc(300)),box('moov',m.mvhd({timescale:1000,duration:2000}))),'no moov':m.ftyp(),webm:Buffer.from('1a45dfa3010000','hex')
  }
  const videos=[],metadata=async input=>{await writeFile(path,input);const v=await media.getVideoMetadata(path);return v?{seconds:value(v.seconds),width:value(v.width),height:value(v.height)}:null}
  for(const [name,input] of Object.entries(video)){const cuts=[];for(let i=0;i<input.length;i+=13)cuts.push(await metadata(input.subarray(0,i)));videos.push({name,input:hex(input),expected:await metadata(input),cuts})}
  const webp=(flags,first='VP8X',riff='RIFF',type='WEBP')=>join2(Buffer.from(riff),Buffer.alloc(4),Buffer.from(type+first),Buffer.alloc(4),Buffer.from([flags,0,0]))
  const stickers=[webp(2),webp(0x12),webp(0),webp(0x10),webp(2,'VP8L'),webp(2,'VP8 '),webp(2,'VP8X','RIFX'),webp(2,'VP8X','RIFF','WAVE'),webp(2).subarray(0,20),webp(2).subarray(0,21),Buffer.alloc(0)].map(input=>({input:hex(input),expected:media.isAnimatedWebp(input)}))
  await writeFile('tests/fixtures/media_metadata.json',JSON.stringify({durations,videos,stickers},null,1)+'\n')
  console.log(`Generated ${durations.length} durations, ${videos.length} videos and ${stickers.length} stickers`)
}finally{await rm(temp,{recursive:true,force:true})}
