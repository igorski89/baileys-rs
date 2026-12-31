// Upstream's defaultReconnectPolicy (packages/baileys/src/Utils/reconnect.ts,
// master #3666 b6a92d5e, with #3522's openForMs), asked about every close
// code, initiator, attempt, pairing state and open time, with Math.random at
// 0, 0.5 and just under 1. The source is run as it is, with the
// DisconnectReason enum taken from Types/index.ts as an object.
// node scripts/generate-reconnect-fixtures.mjs <upstream checkout at b6a92d5e>
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys'),src=join(upstream,'packages/baileys/src')
const temp=await mkdtemp(join(tmpdir(),'baileys-reconnect-'))
try {
	const types=await readFile(join(src,'Types/index.ts'),'utf8')
	const start=types.indexOf('export enum DisconnectReason'),end=types.indexOf('\n}\n',start)+3
	const reconnect=(await readFile(join(src,'Utils/reconnect.ts'),'utf8')).replace(/^import .*$/gm,'')
	// The enum as an object: type stripping can't run an enum.
	const reasons=types.slice(start,end).replace('export enum DisconnectReason {','const DisconnectReason = {').replace(/^(\s*)(\w+) = (\d+),?$/gm,'$1$2: $3,')
	await writeFile(join(temp,'reconnect.mjs'),stripTypeScriptTypes(reasons+reconnect))
	const {defaultReconnectPolicy}=await import(pathToFileURL(join(temp,'reconnect.mjs')).href)
	const random=Math.random
	const ask=(context,value)=>{Math.random=()=>value;try{return defaultReconnectPolicy(context)}finally{Math.random=random}}
	const cases=[]
	for(const statusCode of [401,402,403,405,406,408,409,411,428,440,500,501,503,515])
	for(const initiatedBy of ['local','server','transport'])
	for(const attempt of [0,1,2,3,4,5,6,7,20])
	for(const isLoggedIn of [true,false])
	for(const openForMs of [undefined,0,9999,10000,60000]){
		const context={error:undefined,statusCode,initiatedBy,attempt,isLoggedIn,...(openForMs===undefined?{}:{openForMs})}
		cases.push({statusCode,initiatedBy,attempt,isLoggedIn,openForMs:openForMs??null,lowest:ask(context,0),middle:ask(context,0.5),highest:ask(context,0.999999)})
	}
	await writeFile('tests/fixtures/reconnect.json',JSON.stringify(cases,null,1)+'\n')
	console.log(`Generated ${cases.length} reconnect decisions`)
}finally{await rm(temp,{recursive:true,force:true})}
