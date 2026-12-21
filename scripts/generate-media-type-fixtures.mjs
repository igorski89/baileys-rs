// Upstream's media types as its own code defines them: upload path and HKDF info.
// node scripts/generate-media-type-fixtures.mjs <upstream packages/baileys>
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys'),temp=await mkdtemp(join(tmpdir(),'baileys-media-types-'))
try {
  const defaults=await readFile(join(upstream,'src/Defaults/index.ts'),'utf8'),media=await readFile(join(upstream,'src/Utils/messages-media.ts'),'utf8')
  const tables=defaults.slice(defaults.indexOf('export const MEDIA_PATH_MAP'),defaults.indexOf('export type MediaType'))
  const info=media.slice(media.indexOf('export const hkdfInfoKey'),media.indexOf('\n}\n',media.indexOf('export const hkdfInfoKey'))+3)
  await writeFile(join(temp,'types.mjs'),stripTypeScriptTypes(tables+'\n'+info))
  const t=await import(pathToFileURL(join(temp,'types.mjs')))
  const types=Object.keys(t.MEDIA_HKDF_KEY_MAPPING).map(type=>({type,info:t.hkdfInfoKey(type),path:t.MEDIA_PATH_MAP[type]??null}))
  await writeFile('tests/fixtures/media_types.json',JSON.stringify(types,null,1)+'\n')
  console.log(`Generated ${types.length} media types`)
}finally{await rm(temp,{recursive:true,force:true})}
