// Upstream 7.3.1's defaultReconnectPolicy (Utils/reconnect.ts), asked about
// every close code, initiator, attempt and pairing state, with the jitter's
// random number at its lowest and highest.
// node scripts/generate-reconnect-fixtures.mjs <built upstream packages/baileys>
import {writeFile} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys')
const {defaultReconnectPolicy}=await import(pathToFileURL(join(upstream,'lib/Utils/reconnect.js')).href)
const random=Math.random
const ask=(context,value)=>{Math.random=()=>value;try{return defaultReconnectPolicy(context)}finally{Math.random=random}}
const cases=[]
for(const statusCode of [401,402,403,405,406,408,409,411,428,440,500,501,503,515])
for(const initiatedBy of ['local','server','transport'])
for(const attempt of [0,1,2,3,4,5,6,7,20])
for(const isLoggedIn of [true,false]){
	const context={error:undefined,statusCode,initiatedBy,attempt,isLoggedIn}
	cases.push({statusCode,initiatedBy,attempt,isLoggedIn,lowest:ask(context,0),highest:ask(context,0.999999)})
}
await writeFile('tests/fixtures/reconnect.json',JSON.stringify(cases,null,1)+'\n')
console.log(`Generated ${cases.length} reconnect decisions`)
