// Reads base64 text into a bytes field with upstream's own protococktail
// (v7.4.0, 03a5a0a97c, GHSA-fx4p-8mp6-vxg4) and writes what it reads, or
// that it refuses, as tests/fixtures/proto_bytes.json.
// usage: node scripts/generate-bytes-fixtures.mjs <upstream>/packages/proto/index.js [out]
import { writeFileSync } from 'node:fs'
import { pathToFileURL } from 'node:url'

const [, , index, out = 'tests/fixtures/proto_bytes.json'] = process.argv
const { proto } = await import(pathToFileURL(index).href)
const { ImageMessage } = proto.Message
const texts = [
	// upstream's own cases (packages/proto/test/bytes.test.mjs)
	'AAE=AAEC', 'AQ==AQID', 'AA=A', 'AQI==', 'AQ=====', 'AQI=\n', `AQ=${'A'.repeat(400)}`,
	'A', 'AAECA', 'AA-_', 'AA EC', 'A===', '=', 'AAEC=',
	// more
	'', 'AQID', 'AQI', 'AQI=', 'AQ', 'AQ=', 'AQ==', 'AQIDBA', 'AQIDBA==', 'AQIDBA=', 'AQIDBAU', 'AQIDBAU=',
	'A*==', 'AQ*=', 'AQ=*', 'AQID*', '*AQID', ' AQID', 'AQID ', 'AQID\n', 'AQ\nID', 'AQ==\n', 'AQID=AQID',
	'AQI=garbage', 'AQ==!!', '+/+/', '-_-_', 'AA-A', 'A_AA', 'AQ-=', 'AQ=-', 'é', 'AQé=', '====', 'AB==', 'AB=', 'ABC=', 'ABCD====',
	'////', 'AAAA', 'AAAAAA==', 'AAAAAAA=',
]
for (let length = 0; length < 40; length++) {
	const bytes = Buffer.from(Array.from({ length }, (_, i) => (i * 37 + length) & 255))
	const text = bytes.toString('base64')
	texts.push(text, text.replace(/=+$/, ''))
}
const cases = [...new Set(texts)].map(text => {
	try {
		return { text, bytes: [...ImageMessage.fromObject({ mediaKey: text }).mediaKey] }
	} catch (err) {
		return { text, error: err.message }
	}
})
writeFileSync(out, JSON.stringify(cases, null, '\t') + '\n')
console.log(`${cases.length} cases`)
