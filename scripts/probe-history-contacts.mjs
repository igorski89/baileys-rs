const U='/private/tmp/claude-501/s/450243097316/scratchpad/oracle-r12/up/packages/baileys/src';
const eb = await import(U+'/Utils/event-buffer.ts');
const logger={debug(){},trace(){},info(){},warn(){},error(){},child(){return logger},level:'silent'};
const ev=eb.makeEventBuffer(logger); const seen=[]; ev.on('messaging-history.set',d=>seen.push(JSON.parse(JSON.stringify(d.contacts))));
const set=(contacts)=>({chats:[],contacts,messages:[],syncType:2,progress:null,isLatest:false});
for (const contacts of [[{id:'1@s.whatsapp.net',name:'A'}],[{id:'1@s.whatsapp.net',username:'u',name:undefined}],[{id:'1@s.whatsapp.net'}],[{id:'1@s.whatsapp.net',lid:'9@lid'}],[{id:'1@s.whatsapp.net',phoneNumber:'1@s.whatsapp.net',name:null}]]) {
  ev.buffer(); ev.emit('messaging-history.set',set(contacts)); ev.flush();
}
console.log(JSON.stringify(seen));
