// PN-to-LID session migration (roadmap track 1), from a built, runnable
// upstream 7.3.1 checkout (`pnpm install && pnpm build`, so packages/baileys/lib
// exists): makeLibSignalRepository's own migrateSession over an in-memory key
// store that, like both of upstream's stores, can list ids (`listIds`), so the
// session-id index for contacts without a device list is exercised. Each step
// records its result (or error) and the whole store afterwards. Session rows
// are tagged copies of the libsignal-node record in tests/fixtures/direct.json
// (its registration id is the tag), so the output is the same on every run.
// Status sessions are upstream's `<address>_status` rows.
//   node scripts/generate-migration-fixtures.mjs <upstream 7.3.1 checkout>
import {readFile,writeFile} from 'node:fs/promises'
import {resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const root=resolve(process.argv[2]??'../Baileys')
const lib=p=>import(pathToFileURL(resolve(root,'packages/baileys/lib',p)).href)
const {makeLibSignalRepository}=await lib('Signal/libsignal.js')
const {addTransactionCapability,initAuthCreds}=await lib('Utils/auth-utils.js')
const silent={level:'silent',child(){return silent},trace(){},debug(){},info(){},warn(){},error(){},fatal(){}}
const base=JSON.parse(await readFile('tests/fixtures/direct.json','utf8')).initial.alice
const entry=value=>Object.values(value._sessions)[0]
// R: an open record tagged n; C: closed; the others are rows upstream can't use.
const R=(n,closed=false)=>{const v=structuredClone(base);entry(v).registrationId=n;if(closed)entry(v).indexInfo.closed=1791704700000;return v}
const C=n=>R(n,true)
const noRegistration=n=>{const v=R(n);delete entry(v).registrationId;return v}
const recordRegistration=n=>{const v=noRegistration(n);v.registrationId=n;return v}
const noRatchet=n=>{const v=R(n);entry(v).currentRatchet=null;return v}
const twoEntries=n=>{const v=C(n);const open=structuredClone(entry(R(n+1)));v._sessions['BopenEntry']=open;return v}
const garbageOpen=n=>({_sessions:{x:{registrationId:n,currentRatchet:{rootKey:'not a key'},indexInfo:{closed:-1}}},version:'v1'})
const bad={version:'bad'}

function store(initial,{failFirst=false}={}){
 let data=structuredClone(initial),fail=failFirst
 const keys={
  async get(type,ids){const out={};for(const id of ids){const v=data[type]?.[id];if(v!==undefined&&v!==null)out[id]=structuredClone(v)}return out},
  async set(update){if(fail){fail=false;throw new Error('synthetic write failure')}for(const [type,values] of Object.entries(update)){data[type]??={};for(const [id,v] of Object.entries(values)){if(v===null||v===undefined)delete data[type][id];else data[type][id]=structuredClone(v)}}},
  // Sorted, as this port lists ids; upstream's stores give their own order.
  async *listIds(type){for(const id of Object.keys(data[type]??{}).sort())yield id},
 }
 return {keys,data:()=>data,put:(type,id,v)=>{data[type]??={};data[type][id]=structuredClone(v)}}
}
const repository=s=>makeLibSignalRepository({creds:initAuthCreds(),keys:addTransactionCapability(s.keys,silent,{maxCommitRetries:1,delayBetweenTriesMs:0})},silent)
const clean=data=>Object.fromEntries(Object.entries(data).filter(([,v])=>Object.keys(v).length))

const cases=[
 {name:'open-closed-missing-requested-and-live-target',data:{'device-list':{'100':['0','1','2','3']},session:{'100.0':R(10),'100.1':C(11),'100.3':R(13),'100.7':R(17),'900_1.0':R(90)},'identity-key':{'100.0':[5,1,2]}},steps:[['migrate','100:7@s.whatsapp.net','900@lid'],['migrate','100:7@s.whatsapp.net','900@lid']]},
 {name:'closed-target-is-replaced',data:{'device-list':{'100':['2']},session:{'100.2':R(12),'900_1.2':C(92)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'no-device-list-uses-the-session-index',data:{session:{'100.0':R(10),'100.4':R(14),'100.9':C(19),'101.3':R(23),'100.5_status':R(15),'100_128.99':R(99),'900_1.1':R(91)}},steps:[['migrate','100:2@s.whatsapp.net','900@lid']]},
 {name:'no-device-list-and-no-index-entry',data:{session:{'101.3':R(23),'100_128.5':R(15)}},steps:[['migrate','100:5@s.whatsapp.net','900@lid'],['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'index-is-built-once-per-repository',data:{session:{'100.1':R(11)}},steps:[['migrate','100@s.whatsapp.net','900@lid'],['put','session','102.5',R(25)],['migrate','102@s.whatsapp.net','902@lid'],['reopen'],['migrate','102@s.whatsapp.net','902@lid']]},
 {name:'index-without-session-rows',data:{},steps:[['migrate','100@s.whatsapp.net','900@lid'],['put','session','100.3',R(13)],['migrate','100@s.whatsapp.net','900@lid'],['put','session','100.0',R(10)],['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'index-takes-digit-users-only',data:{session:{'1a.3':R(3),'1a.0':R(4)}},steps:[['migrate','1a@s.whatsapp.net','900@lid']]},
 {name:'index-order-decides-between-two-names-of-a-device',data:{session:{'100.1':R(1),'100.01':R(2)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'device-list-wins-over-the-index',data:{'device-list':{'100':['1']},session:{'100.1':R(11),'100.2':R(12)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'empty-device-list-takes-the-requested-device',data:{'device-list':{'100':[]},session:{'100.0':R(10),'100.7':R(17)}},steps:[['migrate','100:7@s.whatsapp.net','900@lid']]},
 {name:'invalid-directions',data:{session:{'100.0':R(10)}},steps:[['migrate','','900@lid'],['migrate','100@s.whatsapp.net','900@s.whatsapp.net'],['migrate','100@lid','900@lid'],['migrate','invalid','900@lid'],['migrate','100@g.us','900@lid'],['migrate','100@s.whatsapp.net','@lid']]},
 {name:'hosted-row-moves-to-hosted-lid',data:{'device-list':{'100':['99']},session:{'100_128.99':R(99)}},steps:[['migrate','100:99@hosted','900:99@hosted.lid']]},
 {name:'device-99-open-hosted-wins-over-plain',data:{'device-list':{'100':['0','99']},session:{'100.0':R(10),'100.99':R(98),'100_128.99':R(99)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'device-99-closed-hosted-open-plain',data:{'device-list':{'100':['99']},session:{'100.99':R(98),'100_128.99':C(99)}},steps:[['migrate','100:99@hosted','900:99@hosted.lid']]},
 {name:'device-99-both-closed',data:{'device-list':{'100':['99']},session:{'100.99':C(98),'100_128.99':C(99)}},steps:[['migrate','100:99@hosted','900@lid']]},
 {name:'device-99-plain-only-closed',data:{'device-list':{'100':['99']},session:{'100.99':C(98)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'device-99-live-hosted-lid-target',data:{'device-list':{'100':['99']},session:{'100_128.99':R(99),'900_129.99':R(199)}},steps:[['migrate','100:99@hosted','900:99@hosted.lid']]},
 {name:'device-99-hosted-without-device-list',data:{session:{'100_128.99':R(99),'100.0':R(10)}},steps:[['migrate','100:99@hosted','900:99@hosted.lid']]},
 {name:'target-domain-follows-the-device-not-to',data:{'device-list':{'100':['0','4','99']},session:{'100.0':R(10),'100.4':R(14),'100_128.99':R(99)}},steps:[['migrate','100:4@hosted','900:4@hosted.lid']]},
 {name:'lid-device-in-to-is-ignored',data:{'device-list':{'100':['1']},session:{'100.1':R(11)}},steps:[['migrate','100@s.whatsapp.net','900:5@lid']]},
 {name:'status-rows-move-with-their-device',data:{'device-list':{'100':['1','2','3','4','5']},session:{'100.1':R(11),'100.1_status':R(21),'100.2_status':R(22),'100.3':R(13),'100.3_status':C(23),'100.4':C(14),'100.4_status':R(24),'900_1.4_status':R(94),'100.5_status':R(25),'900_1.5_status':C(95)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'device-99-status-rows',data:{'device-list':{'100':['99']},session:{'100.99_status':R(98),'100_128.99_status':R(99),'100_128.99':C(97)}},steps:[['migrate','100:99@hosted','900:99@hosted.lid']]},
 {name:'unusable-rows-stay',data:{'device-list':{'100':['1','2','3','4','5','6','7']},session:{'100.1':bad,'100.2':noRegistration(12),'100.3':recordRegistration(13),'100.4':noRatchet(14),'100.5':twoEntries(15),'100.6':garbageOpen(16),'100.7':R(17),'900_1.7':bad}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'odd-device-strings',data:{'device-list':{'100':['01','1','',' 2','70000','4294967296','-1','1.5','abc','0x3','0x1f','0o17','0b101','1e1','-0','007']},session:{'100.01':R(1),'100.1':R(2),'100.':R(3),'100. 2':R(4),'100.70000':R(5),'100.4294967296':R(6),'100.-1':R(7),'100.1.5':R(8),'100.abc':R(9),'100.0x3':R(10),'100.0x1f':R(14),'100.0o17':R(15),'100.0b101':R(16),'100.1e1':R(11),'100.-0':R(12),'100.007':R(13)}},steps:[['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'duplicate-devices-count-once',data:{'device-list':{'100':['1','1','0']},session:{'100.1':R(11)}},steps:[['migrate','100:1@s.whatsapp.net','900@lid']]},
 {name:'requested-device-without-a-row',data:{'device-list':{'100':['1']},session:{'100.1':C(11)}},steps:[['migrate','100:3@s.whatsapp.net','900@lid']]},
 {name:'a-failed-write-changes-nothing',failFirst:true,data:{'device-list':{'100':['1','2']},session:{'100.1':R(11),'100.2':R(12)}},steps:[['migrate','100@s.whatsapp.net','900@lid'],['migrate','100@s.whatsapp.net','900@lid']]},
 {name:'recreated-source-moves-again',data:{'device-list':{'100':['1']},session:{'100.1':R(11)}},steps:[['migrate','100:1@s.whatsapp.net','900@lid'],['put','session','100.1',R(22)],['migrate','100:1@s.whatsapp.net','900@lid'],['put','session','100.1',R(33)],['migrate','100:1@s.whatsapp.net','901@lid']]},
]
const output=[]
for(const c of cases){
 const s=store(c.data,{failFirst:c.failFirst})
 let repo=repository(s)
 const steps=[]
 for(const step of c.steps){
  const [op,...args]=step
  let result=null,error=null
  if(op==='put')s.put(...args)
  else if(op==='reopen')repo=repository(s)
  else try{result=await repo.migrateSession(...args)}catch(e){error=e.message}
  steps.push({op,args,result,error,storage:clean(structuredClone(s.data()))})
 }
 output.push({name:c.name,data:c.data,steps})
}
await writeFile('tests/fixtures/migration.json',JSON.stringify({cases:output},null,1)+'\n')
console.log(`Generated ${output.length} migration cases from upstream 7.3.1`)
