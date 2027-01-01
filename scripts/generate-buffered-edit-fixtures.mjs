// Upstream master 3398k (eb9f471f, event-buffer.ts's `separateUpdates`), run
// through upstream's own event-buffer.ts on the 7.4 layout (tsx):
//   tsx scripts/generate-buffered-edit-fixtures.mjs <upstream>/packages/baileys
// While buffering, an edit (`update.message.editedMessage`) stays its own
// `messages.update` entry, first in the flushed list, dropped by a delete of
// its key. The harness is generate-event-buffer-fixtures.mjs's, with a fake clock.
import {writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {writeEventBuffer} from './lib/event-buffer-tsx.mjs'
const upstream=resolve(process.argv[2]??'../Baileys'),temp=await mkdtemp(join(tmpdir(),'baileys-buffer-edits-'))
try {
 const {makeEventBuffer}=await writeEventBuffer(upstream,temp),emit=(event,data)=>({op:'emit',event,data})
 const key=(id='M',fromMe=false,remoteJid='200@s.whatsapp.net')=>({id,remoteJid,fromMe})
 const msg=(id='M',text='first')=>({key:key(id),message:{conversation:text},messageTimestamp:10})
 const edit=(id='M',text='second',ms=20000)=>({key:key(id),update:{message:{editedMessage:{message:{conversation:text}}},messageTimestamp:20,editTimestampMs:ms}})
 const status=(id='M',s=3)=>({key:key(id),update:{status:s}})
 const up=(...m)=>emit('messages.upsert',{messages:m,type:'notify'}),upd=(...u)=>emit('messages.update',u),del=(...ids)=>emit('messages.delete',{keys:ids.map(i=>key(i))})
 const streams=[
  // an edit of a buffered message
  [up(msg()),upd(edit())],
  // an edit with nothing buffered for it
  [upd(edit())],
  // an edit of a buffered history message
  [emit('messaging-history.set',{chats:[],contacts:[],messages:[msg()],syncType:2,isLatest:true}),upd(edit())],
  // two edits of one message
  [up(msg()),upd(edit('M','second',20000)),upd(edit('M','third',30000))],
  // an edit and a status in one batch, and a status after it
  [up(msg()),upd(edit(),status()),upd(status('M',4))],
  // a status with nothing buffered, then an edit of the same key
  [upd(status()),upd(edit())],
  // edit, then delete
  [up(msg()),upd(edit()),del('M')],
  // delete, then edit
  [del('M'),upd(edit())],
  // edit, delete of another key
  [upd(edit()),del('N')],
  // delete of all messages in the chat
  [upd(edit()),emit('messages.delete',{jid:'200@s.whatsapp.net',all:true})],
  // one plain update, and one edit in a batch of its own
  [upd(status('N')),upd(edit())],
  // edits of two messages, with updates of others between them
  [up(msg('M'),msg('N')),upd(edit('N','n2',21000)),upd(status('P')),upd(edit('M','m2',22000))],
  // an edit, flush, then an edit in the next window
  [upd(edit()),{op:'flush'},{op:'buffer'},upd(edit('M','third',30000))],
  // destroy drops a held edit
  [upd(edit()),{op:'destroy'},{op:'buffer'},upd(status())],
  // a fromMe edit
  [emit('messages.update',[{key:key('M',true),update:{message:{editedMessage:{message:{conversation:'mine'}}},messageTimestamp:20,editTimestampMs:0}}])],
  // not buffering: an edit goes out at once
  [{op:'flush'},upd(edit())],
  // appended: a notify upsert, an edit, then an append upsert (the held upserts go out early)
  [up(msg()),upd(edit()),emit('messages.upsert',{messages:[msg('N')],type:'append'})],
  // an edit, then the upsert of its message
  [upd(edit()),up(msg())],
  // a recovered message (requestId) for a key with a held edit
  [up(msg()),upd(edit()),emit('messages.upsert',{messages:[msg('M','recovered')],type:'notify',requestId:'R1'})],
  // a delete of all messages in the chat, then an edit
  [emit('messages.delete',{jid:'200@s.whatsapp.net',all:true}),upd(edit())],
  // a held chats.clear, then one batch with a star and an edit
  [emit('chats.clear',{id:'200@s.whatsapp.net',keepStarred:true}),emit('messages.update',[{key:key('N'),update:{starred:true}},edit()])],
 ]
 const originalSet=globalThis.setTimeout,originalClear=globalThis.clearTimeout,cases=[];
 for(const stream of streams){let now=0,next=1;const timers=new Map();globalThis.setTimeout=(fn,delay)=>{const id=next++;timers.set(id,{fn,at:now+delay});return id};globalThis.clearTimeout=id=>timers.delete(id);const b=makeEventBuffer({debug(){},trace(){},warn(){},info(){},error(){},child(){return this}}),out=[],functions=new Map();b.process(map=>out.push(JSON.parse(JSON.stringify(map))));const operations=[{op:'buffer'},...stream,{op:'flush'}],steps=[];
  for(const operation of operations){let result,error;try{switch(operation.op){case'buffer':b.buffer();break;case'flush':result=b.flush();break;case'destroy':b.destroy();b.process(map=>out.push(JSON.parse(JSON.stringify(map))));break;case'emit':{const data=structuredClone(operation.data);if(operation.conditions)for(let i=0;i<operation.conditions.length;i++){const c=operation.conditions[i];if(c)data[i].conditional=d=>c.kind==='throw'?(()=>{throw Error('condition failed')})():c.kind==='false'?false:c.kind==='true'?true:c.kind==='missing'?undefined:(()=>{const chat=d.historySets.chats[data[i].id]||d.chatUpserts[data[i].id];return chat?c.last===null?true:c.last>=Number(chat.lastMessageRecvTimestamp||0):undefined})()};b.emit(operation.event,data);break;}case'begin':{let resolve,reject;const promise=b.createBufferedFunction(()=>new Promise((a,z)=>{resolve=a;reject=z}))();promise.catch(()=>{});functions.set(operation.id,{promise,resolve,reject});break;}case'end':{const f=functions.get(operation.id);operation.success?f.resolve():f.reject(Error('work failed'));try{await f.promise}catch{}break;}case'tick':{const end=operation.now;while(true){const first=[...timers].filter(([,t])=>t.at<=end).sort((a,z)=>a[1].at-z[1].at||a[0]-z[0])[0];if(!first)break;timers.delete(first[0]);now=first[1].at;first[1].fn()}now=end;break;}}}catch(e){error=e.message}steps.push({buffering:b.isBuffering(),result,error,emitted:out.splice(0)})}
  b.destroy();cases.push({operations,steps});
 }
 globalThis.setTimeout=originalSet;globalThis.clearTimeout=originalClear;
 await writeFile('tests/fixtures/event_buffer_edits.json',JSON.stringify({cases},null,2)+'\n');console.log(`Generated ${cases.length} buffered-edit streams`)
}finally{await rm(temp,{recursive:true,force:true})}
