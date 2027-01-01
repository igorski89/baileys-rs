// Upstream master #3637 (768bb81062): whether a video or audio upload gets a streaming
// sidecar, from upstream's own `createStreamableCheck` (Utils/media-sidecar.ts), over
// synthetic MP4 box layouts fed in several chunk sizes.
//
// Usage (tsx from upstream's node_modules, the 7.4 layout):
//   node <tsx>/dist/cli.mjs scripts/generate-streamable-fixtures.mjs <upstream>/packages/baileys [out.json]
import { writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
const upstream = resolve(process.argv[2])
const out = process.argv[3] ?? 'tests/fixtures/streamable.json'
const { createStreamableCheck } = await import(pathToFileURL(join(upstream, 'src/Utils/media-sidecar.ts')).href)
const box = (type, size, body = size - 8) => {
	const b = Buffer.alloc(8 + Math.max(body, 0))
	b.writeUInt32BE(size >>> 0, 0)
	b.write(type, 4, 'latin1')
	return b
}
const large = (type, size) => {
	const b = Buffer.alloc(Number(size))
	b.writeUInt32BE(1, 0)
	b.write(type, 4, 'latin1')
	b.writeBigUInt64BE(BigInt(size), 8)
	return b
}
const cat = (...parts) => Buffer.concat(parts)
const inputs = {
	empty: Buffer.alloc(0),
	moovFirst: cat(box('ftyp', 24), box('moov', 40), box('mdat', 64)),
	mdatFirst: cat(box('ftyp', 24), box('mdat', 64), box('moov', 40)),
	freeThenMdat: cat(box('ftyp', 20), box('free', 8), box('mdat', 30), box('moov', 16)),
	freeThenMoov: cat(box('ftyp', 20), box('free', 100), box('moov', 16), box('mdat', 30)),
	notMp4: Buffer.from('OggS\0\x02\0\0\0\0\0\0\0\0hello world, this is not an mp4 file', 'latin1'),
	shortHeader: Buffer.from('\0\0\0', 'latin1'),
	ftypOnly: box('ftyp', 24),
	ftypTruncated: box('ftyp', 24).subarray(0, 12),
	sizeZero: cat(box('ftyp', 16), box('mdat', 0, 20)),
	sizeBroken: cat(box('ftyp', 16), box('wide', 4, 0), box('mdat', 20)),
	sizeEight: cat(box('ftyp', 16), box('free', 8), box('mdat', 16)),
	large64ThenMdat: cat(box('ftyp', 16), large('free', 40), box('mdat', 16)),
	large64ThenMoov: cat(box('ftyp', 16), large('wide', 24), box('moov', 16)),
	largeMdat: cat(box('ftyp', 16), large('mdat', 32)),
	large64Broken: cat(box('ftyp', 16), (() => { const b = large('free', 16); b.writeBigUInt64BE(8n, 8); return b })(), box('mdat', 16)),
	moovAsFirst: cat(box('moov', 16), box('mdat', 16)),
	mdatAsFirst: cat(box('mdat', 16), box('moov', 16))
}
const cases = []
for (const [name, data] of Object.entries(inputs)) {
	for (const chunk of [1, 3, 7, 16, 1 << 20]) {
		const check = createStreamableCheck()
		for (let i = 0; i < data.length; i += chunk) check.update(data.subarray(i, i + chunk))
		cases.push({ name, chunk, data: data.toString('hex'), streamable: check.isStreamable() })
	}
}
await writeFile(out, JSON.stringify({ cases }, null, 2) + '\n')
console.log(`Generated ${cases.length} streamable checks from upstream`)
