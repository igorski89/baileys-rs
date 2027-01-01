// Load upstream's own event-buffer.ts through the tsx loader (7.4 layout), instead of slicing it.
import {writeFile} from 'node:fs/promises'
import {join} from 'node:path'
import {pathToFileURL} from 'node:url'
export async function writeEventBuffer(upstream,temp) {
 const url=pathToFileURL(join(upstream,'src/Utils/event-buffer.ts')).href
 await writeFile(join(temp,'event-buffer.mjs'),`export * from ${JSON.stringify(url)}\n`)
 return import(pathToFileURL(join(temp,'event-buffer.mjs')))
}
