// Upstream 8cce3772 (#3288): what processSyncAction emits for a REMOVE, as
// upstream's own code gives it. Run with upstream's tsx from its packages/baileys:
//   tsx scripts/probe-app-state-removes.mjs <upstream>/packages/baileys/src > tests/fixtures/app_state_removes.json
const U=process.argv[2]
const {proto}=await import(U+'/../WAProto/index.js')
const cu=await import(U+'/Utils/chat-utils.ts')
const me={id:'100@s.whatsapp.net',lid:'101@lid',name:'Me'}
const logger={debug(){},trace(){},info(){},warn(){},error(){},child(){return logger},level:'silent'}
const cases=[
 [{lidContactAction:{}},['lid_contact','123@lid']],
 [{lidContactAction:{fullName:'Old'}},['lid_contact','123@lid']],
 [{},['lid_contact','123@lid']],
 [{lidContactAction:{}},['lid_contact','']],
 [{lidContactAction:{}},['lid_contact']],
 [{contactAction:{fullName:'Old'}},['contact','200@s.whatsapp.net']],
 [{},['contact','']],
 [{starAction:{starred:true}},['star','200@s.whatsapp.net','S','0','0']],
 [{deleteMessageForMeAction:{}},['deleteMessageForMe','g@g.us','D','0','300@s.whatsapp.net']],
 [{muteAction:{muted:true}},['mute','200@s.whatsapp.net']],
]
const out=[]
for(const [obj,index] of cases)for(const mode of ['normal','initial']){
 const action=proto.SyncActionValue.decode(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(obj)).finish())
 const events=[]
 const ev={emit:(event,data)=>{events.push({event,data,keys:Array.isArray(data)?data.map(d=>Object.keys(d)):Object.keys(data)});events.at(-1).data=JSON.parse(JSON.stringify(data))}}
 cu.processSyncAction({syncAction:{value:action},index,operation:proto.SyncdMutation.SyncdOperation.REMOVE},ev,me,mode==='normal'?undefined:{accountSettings:{unarchiveChats:false}},logger)
 out.push({action:Buffer.from(proto.SyncActionValue.encode(action).finish()).toString('hex'),index,mode,events})
}
console.log(JSON.stringify({source:'processSyncAction at upstream b3c2d0c5',cases:out},null,1))
