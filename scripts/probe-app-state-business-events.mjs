// Upstream master #3399 (c0a39ac0, app-state part): `labels.sublist`,
// `chat-notes.update`, `labels.reorder` and `quick-replies.update` from
// processSyncAction, as upstream's own code gives them. Run with upstream's tsx
// from its packages/baileys:
//   tsx scripts/probe-app-state-business-events.mjs <upstream>/packages/baileys/src > tests/fixtures/app_state_business_events.json
const U=process.argv[2]
const {proto}=await import(U+'/../WAProto/index.js')
const cu=await import(U+'/Utils/chat-utils.ts')
const me={id:'100@s.whatsapp.net',lid:'101@lid',name:'Me'}
const logger={debug(){},trace(){},info(){},warn(){},error(){},child(){return logger},level:'silent'}
const SET=proto.SyncdMutation.SyncdOperation.SET,REMOVE=proto.SyncdMutation.SyncdOperation.REMOVE
const cases=[]
const add=(obj,index,operation=SET)=>cases.push([obj,index,operation])
// label_sublist: the id goes through JavaScript's Number()
for(const id of ['5',' 12 ','1e3','0x10','1.0','','  ','-3','9007199254740993','9007199254740991','abc','Infinity'])
 for(const op of [SET,REMOVE])add({labelSublistAction:{subListId:7}},['label_sublist',id,'200@s.whatsapp.net'],op)
for(const chat of ['200@s.whatsapp.net','300@lid','g@g.us','200:3@s.whatsapp.net','bad','a@b@c',' 200@s.whatsapp.net','','@s.whatsapp.net'])
 add({labelSublistAction:{subListId:2}},['label_sublist','5',chat])
add({labelSublistAction:{subListId:0}},['label_sublist','5','200@s.whatsapp.net'])
add({labelSublistAction:{}},['label_sublist','5','200@s.whatsapp.net'])
add({},['label_sublist','5','200@s.whatsapp.net'])
add({},['label_sublist','5','200@s.whatsapp.net'],REMOVE)
add({labelSublistAction:{subListId:2}},['label_sublist','5'])
add({muteAction:{muted:true}},['label_sublist','5','200@s.whatsapp.net'])
// note_edit
add({noteEditAction:{deleted:true}},['note_edit','N1'])
add({noteEditAction:{deleted:true,type:0,chatJid:'200@s.whatsapp.net'}},['note_edit','N1'])
add({noteEditAction:{deleted:true}},['note_edit',''])
add({noteEditAction:{deleted:true}},['note_edit','N1'],REMOVE)
for(const type of [0,1,undefined])for(const chatJid of ['200@s.whatsapp.net','300@lid','g@g.us','200:2@s.whatsapp.net','bad',undefined])
 add({noteEditAction:{...(type===undefined?{}:{type}),...(chatJid===undefined?{}:{chatJid}),unstructuredContent:'Hello ☕',createdAt:1700000000123},timestamp:1700000000999},['note_edit','N2'])
add({noteEditAction:{type:0,chatJid:'200@s.whatsapp.net'}},['note_edit','N3'])
add({noteEditAction:{type:1,chatJid:'300@lid',unstructuredContent:''}},['note_edit','N3'])
add({noteEditAction:{type:0,chatJid:'300@lid',deleted:false,createdAt:0},timestamp:0},['note_edit','N3'])
add({muteAction:{muted:true}},['note_edit','N4'])
add({},['note_edit','N4'])
// label_reordering
add({labelReorderingAction:{sortedLabelIds:[3,1,-1004,2]}},['label_reordering'])
add({labelReorderingAction:{sortedLabelIds:[]}},['label_reordering'])
add({labelReorderingAction:{}},['label_reordering'])
add({},['label_reordering'])
add({muteAction:{muted:false}},['label_reordering','200@s.whatsapp.net'])
add({labelReorderingAction:{sortedLabelIds:[1]}},['label_reordering'],REMOVE)
// quick_reply
add({quickReplyAction:{shortcut:'hi',message:'Hello ☕',keywords:['a','b'],count:3,associatedLabelIds:['7']}},['quick_reply','1699990000'])
add({quickReplyAction:{shortcut:'hi',message:'Hello'}},['quick_reply','1699990000'])
add({quickReplyAction:{deleted:true}},['quick_reply','1699990000'])
add({quickReplyAction:{deleted:false,shortcut:'hi'}},['quick_reply','1699990000'])
add({quickReplyAction:{message:'Hello'}},['quick_reply','1699990000'])
add({quickReplyAction:{shortcut:'',message:'x'}},['quick_reply','1699990000'])
add({quickReplyAction:{shortcut:'hi',message:'Hello'}},['quick_reply',''])
add({quickReplyAction:{shortcut:'hi',message:'Hello'}},['quick_reply'])
add({},['quick_reply','1699990000'])
add({favoritesAction:{favorites:[{id:'a@s.whatsapp.net'}]}},['quick_reply','1699990000'])
add({quickReplyAction:{shortcut:'hi',message:'Hello'}},['quick_reply','1699990000'],REMOVE)
// other index types still take their own branches
add({quickReplyAction:{shortcut:'hi',message:'Hello'}},['mute','200@s.whatsapp.net'])
add({noteEditAction:{deleted:true}},['favorites'])
const out=[]
for(const [obj,index,operation] of cases)for(const mode of ['normal','initial']){
 const action=proto.SyncActionValue.decode(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(obj)).finish())
 const events=[]
 const ev={emit:(event,data)=>{events.push({event,data:JSON.parse(JSON.stringify(data))})}}
 cu.processSyncAction({syncAction:{value:action},index,operation},ev,me,mode==='normal'?undefined:{accountSettings:{unarchiveChats:false}},logger)
 out.push({action:Buffer.from(proto.SyncActionValue.encode(action).finish()).toString('hex'),index,operation,mode,events})
}
console.log(JSON.stringify({source:'processSyncAction at upstream b3c2d0c5',cases:out},null,1))
