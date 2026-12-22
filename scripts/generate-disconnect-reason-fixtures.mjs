// Upstream's DisconnectReason close codes, read from its own enum.
// node scripts/generate-disconnect-reason-fixtures.mjs <upstream packages/baileys>
import {readFile,writeFile} from 'node:fs/promises'
import {join,resolve} from 'node:path'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys')
const types=await readFile(join(upstream,'src/Types/index.ts'),'utf8')
const start=types.indexOf('export enum DisconnectReason {'),end=types.indexOf('\n}',start)
if(start<0||end<0)throw new Error('DisconnectReason not found')
const body=types.slice(start,end).replace(/\/\*[\s\S]*?\*\//g,'')
const reasons=Object.fromEntries([...body.matchAll(/^\s*(\w+)\s*=\s*(\d+)/gm)].map(([,name,code])=>[name,Number(code)]))
await writeFile('tests/fixtures/disconnect_reason.json',JSON.stringify(reasons,null,1)+'\n')
console.log(`Generated ${Object.keys(reasons).length} disconnect reasons`)
