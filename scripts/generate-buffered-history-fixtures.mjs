// Upstream master #3640 (1297d62a, `historyWithoutIsLatest`) and #3464
// (c4ef88ce, `sendOtherHistory`), run through upstream's own event-buffer.ts
// on the 7.4 layout (tsx):
//   tsx scripts/generate-buffered-history-fixtures.mjs <upstream>/packages/baileys
// Held history whose sync chunks all came without `isLatest` goes out without
// it; history of another request (both with a numeric syncType, different
// peerDataRequestSessionId) first sends what is held. The harness is
// generate-buffered-edit-fixtures.mjs's, with a fake clock.
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {writeEventBuffer} from './lib/event-buffer-tsx.mjs'
const upstream=resolve(process.argv[2]??'../Baileys'),temp=await mkdtemp(join(tmpdir(),'baileys-buffer-history-'))
try {
 const {makeEventBuffer}=await writeEventBuffer(upstream,temp),emit=(event,data)=>({op:'emit',event,data})
 const key=(id='M',remoteJid='200@s.whatsapp.net')=>({id,remoteJid,fromMe:false})
 const msg=(id='M',text='first')=>({key:key(id),message:{conversation:text},messageTimestamp:10})
 const hist=(over={},id)=>emit('messaging-history.set',{chats:[],contacts:[],messages:id?[msg(id)]:[],...over})
 const onDemand=(session='S1',id,over={})=>hist({syncType:6,progress:null,chunkOrder:1,peerDataRequestSessionId:session,...over},id)
 const sync=(over={},id)=>hist({syncType:2,progress:50,chunkOrder:null,peerDataRequestSessionId:null,...over},id)
 const up=(...m)=>emit('messages.upsert',{messages:m,type:'notify'})
 const streams=[
  // an on-demand answer alone: no isLatest
  [onDemand('S1','A')],
  // two chunks of one answer
  [onDemand('S1','A',{chunkOrder:1}),onDemand('S1','B',{chunkOrder:2})],
  // answers to two requests
  [onDemand('S1','A'),onDemand('S2','B')],
  // first sync, then an answer
  [sync({isLatest:true},'A'),onDemand('S1','B')],
  // an answer, then first sync
  [onDemand('S1','A'),sync({isLatest:false},'B')],
  // first sync chunks: one with isLatest false, one without
  [sync({isLatest:false},'A'),sync({progress:80},'B')],
  // the first chunk without isLatest, a later one with it
  [sync({},'A'),sync({isLatest:true,progress:100},'B')],
  // a chunk without isLatest after one with it
  [sync({isLatest:true},'A'),sync({},'B')],
  // isLatest null counts as given
  [sync({isLatest:null},'A')],
  // imported history alone
  [hist({},'A')],
  // imported history, then an answer
  [hist({},'A'),onDemand('S1','B')],
  // an answer, then imported history
  [onDemand('S1','A'),hist({},'B')],
  // an empty session id is none
  [sync({peerDataRequestSessionId:'',isLatest:true},'A'),sync({progress:90},'B')],
  // a held upsert goes out with the held history
  [onDemand('S1','A'),up(msg('U')),onDemand('S2','B')],
  // a held chats.clear goes out with it too
  [onDemand('S1','A'),emit('chats.clear',{id:'200@s.whatsapp.net'}),onDemand('S2','B')],
  // not buffering: each goes out at once
  [{op:'flush'},onDemand('S1','A'),onDemand('S2','B')],
  // a flush between two answers of one request
  [onDemand('S1','A'),{op:'flush'},{op:'buffer'},onDemand('S1','B')],
  // three requests
  [onDemand('S1','A'),onDemand('S2','B'),onDemand('S3','C')],
  // a chunk without messages between answers
  [onDemand('S1'),onDemand('S2','B')],
 ]
 const originalSet=globalThis.setTimeout,originalClear=globalThis.clearTimeout,cases=[];
 for(const stream of streams){let now=0,next=1;const timers=new Map();globalThis.setTimeout=(fn,delay)=>{const id=next++;timers.set(id,{fn,at:now+delay});return id};globalThis.clearTimeout=id=>timers.delete(id);const b=makeEventBuffer({debug(){},trace(){},warn(){},info(){},error(){},child(){return this}}),out=[],functions=new Map();b.process(map=>out.push(JSON.parse(JSON.stringify(map))));const operations=[{op:'buffer'},...stream,{op:'flush'}],steps=[];
  for(const operation of operations){let result,error;try{switch(operation.op){case'buffer':b.buffer();break;case'flush':result=b.flush();break;case'destroy':b.destroy();b.process(map=>out.push(JSON.parse(JSON.stringify(map))));break;case'emit':{const data=structuredClone(operation.data);if(operation.conditions)for(let i=0;i<operation.conditions.length;i++){const c=operation.conditions[i];if(c)data[i].conditional=d=>c.kind==='throw'?(()=>{throw Error('condition failed')})():c.kind==='false'?false:c.kind==='true'?true:c.kind==='missing'?undefined:(()=>{const chat=d.historySets.chats[data[i].id]||d.chatUpserts[data[i].id];return chat?c.last===null?true:c.last>=Number(chat.lastMessageRecvTimestamp||0):undefined})()};b.emit(operation.event,data);break;}case'begin':{let resolve,reject;const promise=b.createBufferedFunction(()=>new Promise((a,z)=>{resolve=a;reject=z}))();promise.catch(()=>{});functions.set(operation.id,{promise,resolve,reject});break;}case'end':{const f=functions.get(operation.id);operation.success?f.resolve():f.reject(Error('work failed'));try{await f.promise}catch{}break;}case'tick':{const end=operation.now;while(true){const first=[...timers].filter(([,t])=>t.at<=end).sort((a,z)=>a[1].at-z[1].at||a[0]-z[0])[0];if(!first)break;timers.delete(first[0]);now=first[1].at;first[1].fn()}now=end;break;}}}catch(e){error=e.message}steps.push({buffering:b.isBuffering(),result,error,emitted:out.splice(0)})}
  b.destroy();cases.push({operations,steps});
 }
 globalThis.setTimeout=originalSet;globalThis.clearTimeout=originalClear;
 await writeFile('tests/fixtures/event_buffer_history.json',JSON.stringify({cases},null,2)+'\n');console.log(`Generated ${cases.length} buffered-history streams`)
}finally{await rm(temp,{recursive:true,force:true})}
