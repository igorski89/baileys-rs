const U='/private/tmp/claude-501/s/450243097316/scratchpad/oracle-r12/up/packages/baileys/src';
const { proto } = await import(U+'/../WAProto/index.js').catch(()=>import(U+'/index.ts'));
const cu = await import(U+'/Utils/chat-utils.ts');
const eb = await import(U+'/Utils/event-buffer.ts');
const me={id:'100@s.whatsapp.net',lid:'101@lid',name:'Me'};
const logger={debug(){},trace(){},info(){},warn(){},error(){},child(){return logger},level:'silent'};
const cases=[
 [{clearChatAction:{messageRange:{lastMessageTimestamp:1700000000}}},['clearChat','chat@s.whatsapp.net','0','0']],
 [{clearChatAction:{messageRange:{lastMessageTimestamp:1700000000,lastSystemMessageTimestamp:5,messages:[{key:{remoteJid:'chat@s.whatsapp.net',id:'M',fromMe:true},timestamp:1699999999}]}}},['clearChat','chat@s.whatsapp.net','1','0']],
 [{clearChatAction:{}},['clearChat','chat@s.whatsapp.net','0','0']],
 [{},['clearChat','chat@s.whatsapp.net','0','0']],
 [{clearChatAction:{messageRange:{lastMessageTimestamp:1}}},['clearChat','','0','0']],
 [{clearChatAction:{messageRange:{lastMessageTimestamp:0}}},['clearChat','chat@s.whatsapp.net']],
 [{chatLockSettings:{hideLockedChats:true,secretCode:{transformedData:Buffer.from([1,2,3])}}},['setting_chatLock']],
 [{chatLockSettings:{hideLockedChats:false}},['setting_chatLock']],
 [{chatLockSettings:{}},['setting_chatLock']],
 [{favoritesAction:{favorites:[{id:'a@s.whatsapp.net'},{},{id:''},{id:'b@lid'}]}},['favorites']],
 [{favoritesAction:{favorites:[]}},['favorites']],
 [{favoritesAction:{}},['favorites']],
 [{lockChatAction:{locked:true},chatLockSettings:{hideLockedChats:true}},['setting_chatLock']],
 [{chatLockSettings:{hideLockedChats:true},favoritesAction:{favorites:[{id:'x@lid'}]}},['favorites']],
 [{deleteChatAction:{},clearChatAction:{messageRange:{lastMessageTimestamp:1}}},['clearChat','chat@s.whatsapp.net','0','0']],
];
const out=[];
for (const [obj,index] of cases) for (const mode of ['normal','initial']) {
  const action=proto.SyncActionValue.decode(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(obj)).finish());
  const events=[];
  const ev={emit:(event,data)=>{events.push({event,data:JSON.parse(JSON.stringify(data))})}};
  cu.processSyncAction({syncAction:{value:action},index},ev,me,mode==='normal'?undefined:{accountSettings:{unarchiveChats:false}},logger);
  out.push({action:Buffer.from(proto.SyncActionValue.encode(action).finish()).toString('hex'),index,mode,events});
}
// buffer cases
const buf=[];
{
 const ev=eb.makeEventBuffer(logger); const seen=[]; ev.on('event',d=>seen.push(Object.keys(d)));
 const id='15550000001@s.whatsapp.net';
 ev.buffer();
 ev.emit('messages.upsert',{messages:[{key:{remoteJid:id,id:'A'}}],type:'notify'});
 ev.emit('chats.clear',{id,keepStarred:false,messageRange:{lastMessageTimestamp:1700000000}});
 ev.emit('chats.update',[{id,unreadCount:1}]);
 ev.flush(); buf.push({name:'clear after upsert',seen});
}
{
 const ev=eb.makeEventBuffer(logger); const seen=[]; ev.on('event',d=>seen.push(JSON.parse(JSON.stringify(d))));
 const id='15550000001@s.whatsapp.net';
 ev.buffer();
 ev.emit('messages.update',[{key:{remoteJid:id,id:'A'},update:{starred:true}}]);
 ev.emit('chats.clear',{id,keepStarred:true,messageRange:{lastMessageTimestamp:1700000000}});
 ev.emit('messages.update',[{key:{remoteJid:id,id:'B'},update:{starred:false}},{key:{remoteJid:id,id:'C'},update:{status:3}}]);
 ev.emit('messages.update',[{key:{remoteJid:id,id:'D'},update:{status:4}}]);
 ev.flush(); buf.push({name:'stars around a clear',seen});
}
console.log(JSON.stringify({actions:out,buffer:buf},null,1));
