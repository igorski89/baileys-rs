// Upstream master #3299 (903c16b4, nested JIDs refused) and #3611 (5fe5f426,
// the decoder rewrite): run upstream's own `decodeDecompressedBinaryNode` on a
// corpus of byte strings and write what it returns or throws, to
// tests/fixtures/binary_decode.json. A frame the decoder refuses ends the
// connection upstream (socket.ts `onMessageReceived` → `onConnectionEnd`), so
// acceptance is what the test compares; error texts are kept for reading only.
// Run with upstream's tsx from a worktree at b3c2d0c5 (node_modules linked):
//   tsx scripts/generate-binary-decode-fixtures.mjs <upstream>/packages/baileys/src > tests/fixtures/binary_decode.json
const U = process.argv[2]
const { decodeDecompressedBinaryNode } = await import(U + '/WABinary/decode.ts')
const constants = await import(U + '/WABinary/constants.ts')
const { TAGS, SINGLE_BYTE_TOKENS, DOUBLE_BYTE_TOKENS } = constants
const opts = { TAGS, SINGLE_BYTE_TOKENS, DOUBLE_BYTE_TOKENS }

const b8 = s => [TAGS.BINARY_8, Buffer.from(s).length, ...Buffer.from(s)]
const u32 = n => {
	const b = Buffer.alloc(4)
	b.writeUInt32BE(n)
	return [...b]
}
const JIDS = { JID_PAIR: TAGS.JID_PAIR, AD_JID: TAGS.AD_JID, FB_JID: TAGS.FB_JID, INTEROP_JID: TAGS.INTEROP_JID }
// A valid JID of each kind, as an attribute value.
const jid = {
	JID_PAIR: [TAGS.JID_PAIR, ...b8('12345'), ...b8('s.whatsapp.net')],
	AD_JID: [TAGS.AD_JID, 1, 3, ...b8('900')],
	FB_JID: [TAGS.FB_JID, ...b8('alice'), 0, 1, ...b8('msgr')],
	INTEROP_JID: [TAGS.INTEROP_JID, ...b8('bob'), 0, 1, 0, 2, ...b8('interop')]
}
const attr = value => [TAGS.LIST_8, 3, ...b8('a'), ...b8('from'), ...value]
const content = value => [TAGS.LIST_8, 2, ...b8('a'), ...value]

const cases = []
const add = (name, bytes) => cases.push({ name, bytes })

// Each JID kind where it is allowed: attribute value, content, attribute key, node tag.
for (const [k, v] of Object.entries(jid)) {
	add(`${k} attribute`, attr(v))
	add(`${k} content`, content(v))
	add(`${k} attribute key`, [TAGS.LIST_8, 3, ...b8('a'), ...v, ...b8('x')])
	add(`${k} as node tag`, [TAGS.LIST_8, 1, ...v])
}
// A JID inside each part of each JID kind.
for (const [inner, tag] of Object.entries(JIDS)) {
	const nested = jid[inner]
	add(`${inner} in JID_PAIR user`, attr([TAGS.JID_PAIR, ...nested, ...b8('s')]))
	add(`${inner} in JID_PAIR server`, attr([TAGS.JID_PAIR, ...b8('u'), ...nested]))
	add(`${inner} in AD_JID user`, attr([TAGS.AD_JID, 0, 0, ...nested]))
	add(`${inner} in FB_JID user`, attr([TAGS.FB_JID, ...nested, 0, 1, ...b8('msgr')]))
	add(`${inner} in FB_JID server`, attr([TAGS.FB_JID, ...b8('u'), 0, 1, ...nested]))
	add(`${inner} in INTEROP_JID user`, attr([TAGS.INTEROP_JID, ...nested, 0, 1, 0, 2, ...b8('interop')]))
	add(`${inner} in INTEROP_JID server`, attr([TAGS.INTEROP_JID, ...b8('bob'), 0, 1, 0, 2, ...nested]))
	add(`bare ${inner} tag in JID_PAIR user`, attr([TAGS.JID_PAIR, tag]))
	add(`bare ${inner} tag in content JID_PAIR server`, content([TAGS.JID_PAIR, ...b8('u'), tag]))
}
add('deeply repeated JID_PAIR', attr(Array(300).fill(TAGS.JID_PAIR)))
// JID parts: tokens, empty, packed and dictionary values.
add('JID_PAIR empty user', attr([TAGS.JID_PAIR, TAGS.LIST_EMPTY, ...b8('s.whatsapp.net')]))
add('JID_PAIR empty server', attr([TAGS.JID_PAIR, ...b8('u'), TAGS.LIST_EMPTY]))
add('JID_PAIR token server', attr([TAGS.JID_PAIR, ...b8('u'), SINGLE_BYTE_TOKENS.indexOf('s.whatsapp.net')]))
add('JID_PAIR nibble user', attr([TAGS.JID_PAIR, TAGS.NIBBLE_8, 0x83, 0x12, 0x34, 0x5f, ...b8('s.whatsapp.net')]))
add('JID_PAIR dictionary user', attr([TAGS.JID_PAIR, TAGS.DICTIONARY_0, 0, ...b8('s')]))
add('JID_PAIR invalid tag user', attr([TAGS.JID_PAIR, 0xf0, ...b8('s')]))
add('JID_PAIR list tag user', attr([TAGS.JID_PAIR, TAGS.LIST_8, ...b8('s')]))
for (const domain of [0, 1, 2, 128, 129, 200]) for (const device of [0, 1, 99])
	add(`AD_JID domain ${domain} device ${device}`, attr([TAGS.AD_JID, domain, device, ...b8('900')]))
add('AD_JID empty user', attr([TAGS.AD_JID, 1, 0, TAGS.LIST_EMPTY]))
add('FB_JID empty server', attr([TAGS.FB_JID, ...b8('u'), 0, 1, TAGS.LIST_EMPTY]))
add('FB_JID large device', attr([TAGS.FB_JID, ...b8('u'), 0xff, 0xff, ...b8('msgr')]))
// INTEROP_JID's optional server: absent, unreadable or cut short falls back to `interop`.
const interop = [TAGS.INTEROP_JID, ...b8('bob'), 0, 1, 0, 2]
add('INTEROP_JID server absent at end', attr(interop))
add('INTEROP_JID server absent, then attribute', [TAGS.LIST_8, 5, ...b8('a'), ...b8('from'), ...interop, ...b8('k'), ...b8('v')])
add('INTEROP_JID server invalid tag', attr([...interop, 0xf0]))
add('INTEROP_JID server cut short', attr([...interop, TAGS.BINARY_8, 9, 0x61]))
add('INTEROP_JID server bad nibble', attr([...interop, TAGS.NIBBLE_8, 1, 0xd0]))
add('INTEROP_JID server bad dictionary', attr([...interop, TAGS.DICTIONARY_3, 0xff]))
add('INTEROP_JID server list tag', attr([...interop, TAGS.LIST_8]))
add('INTEROP_JID server token', attr([...interop, 1]))
add('INTEROP_JID cut in device', attr([TAGS.INTEROP_JID, ...b8('bob'), 0]))
// Packed strings.
for (let n = 0; n < 16; n++) {
	add(`NIBBLE_8 value ${n}`, attr([TAGS.NIBBLE_8, 1, (1 << 4) | n]))
	add(`HEX_8 value ${n}`, attr([TAGS.HEX_8, 1, (10 << 4) | n]))
}
add('NIBBLE_8 odd flag', attr([TAGS.NIBBLE_8, 0x82, 0x12, 0x3f]))
add('NIBBLE_8 odd flag on empty', attr([TAGS.NIBBLE_8, 0x80]))
add('NIBBLE_8 empty', attr([TAGS.NIBBLE_8, 0]))
add('NIBBLE_8 cut short', attr([TAGS.NIBBLE_8, 3, 0x12]))
add('NIBBLE_8 invalid before missing byte', [TAGS.LIST_8, 2, 1, TAGS.NIBBLE_8, 0x82, 0x1e])
add('NIBBLE_8 receipt id with :0', attr([TAGS.NIBBLE_8, 0x85, 0x35, 0x70, 0x12, 0x9c, 0x0f]))
add('HEX_8 odd flag', attr([TAGS.HEX_8, 0x81, 0xaf]))
add('HEX_8 content', content([TAGS.HEX_8, 2, 0xab, 0xcd]))
// Dictionary tokens.
for (let d = 0; d < 4; d++) {
	add(`DICTIONARY_${d} first`, attr([TAGS.DICTIONARY_0 + d, 0]))
	add(`DICTIONARY_${d} last`, attr([TAGS.DICTIONARY_0 + d, DOUBLE_BYTE_TOKENS[d].length - 1]))
	add(`DICTIONARY_${d} past the end`, attr([TAGS.DICTIONARY_0 + d, DOUBLE_BYTE_TOKENS[d].length]))
	add(`DICTIONARY_${d} byte 255`, attr([TAGS.DICTIONARY_0 + d, 255]))
}
add('DICTIONARY cut short', attr([TAGS.DICTIONARY_0]))
// Single-byte tokens and tags that are no string.
for (const t of [1, 2, SINGLE_BYTE_TOKENS.length - 1, SINGLE_BYTE_TOKENS.length, 235, 240, 241, 242, 243, 244])
	add(`string tag ${t}`, attr([t]))
add('LIST_8 as string', attr([TAGS.LIST_8, 0]))
add('LIST_16 as string', attr([TAGS.LIST_16, 0, 0]))
// Binary strings and content.
add('BINARY_8 utf-8', attr(b8('héllo ✓')))
add('BINARY_8 invalid utf-8', attr([TAGS.BINARY_8, 2, 0xff, 0xfe]))
add('BINARY_8 cut short', attr([TAGS.BINARY_8, 5, 0x61]))
add('BINARY_20 attribute', attr([TAGS.BINARY_20, 0, 0, 2, 0x68, 0x69]))
add('BINARY_20 high bits set', attr([TAGS.BINARY_20, 0xf0, 0, 2, 0x68, 0x69]))
add('BINARY_20 content high bits set', content([TAGS.BINARY_20, 0x30, 0, 1, 7]))
add('BINARY_32 attribute', attr([TAGS.BINARY_32, ...u32(2), 0x68, 0x69]))
add('BINARY_32 oversized attribute', attr([TAGS.BINARY_32, ...u32(0xffffffff), 0x61]))
add('BINARY_32 oversized content', content([TAGS.BINARY_32, ...u32(0x80000000), 1, 2, 3]))
add('BINARY_8 content', content([TAGS.BINARY_8, 3, 1, 2, 3]))
add('BINARY_8 empty content', content([TAGS.BINARY_8, 0]))
add('token content', content([3]))
add('empty string content', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_EMPTY])
// Node shapes.
add('node with no list', [TAGS.LIST_EMPTY])
add('node list size 0 with header', [TAGS.LIST_8, 0, ...b8('a')])
add('node empty tag', [TAGS.LIST_8, 1, TAGS.LIST_EMPTY])
add('node empty binary tag', [TAGS.LIST_8, 1, TAGS.BINARY_8, 0])
add('node token tag', [TAGS.LIST_8, 1, 5])
add('node LIST_16 size', [TAGS.LIST_16, 0, 3, ...b8('a'), ...b8('k'), ...b8('v')])
add('node invalid list tag', [TAGS.BINARY_8, 1, ...b8('a')])
add('node duplicate attribute', [TAGS.LIST_8, 5, ...b8('a'), ...b8('k'), ...b8('1'), ...b8('k'), ...b8('2')])
add('node empty attribute key', [TAGS.LIST_8, 3, ...b8('a'), TAGS.LIST_EMPTY, ...b8('v')])
add('node children', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_8, 2, TAGS.LIST_8, 1, ...b8('b'), TAGS.LIST_8, 1, ...b8('c')])
add('node empty children list', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_EMPTY])
add('node LIST_8 0 children', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_8, 0])
add('node LIST_16 children', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_16, 0, 1, TAGS.LIST_8, 1, ...b8('b')])
add('node child cut short', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_8, 2, TAGS.LIST_8, 1, ...b8('b')])
add('node child invalid', [TAGS.LIST_8, 2, ...b8('a'), TAGS.LIST_8, 1, TAGS.LIST_8, 0])
add('node cut in attributes', [TAGS.LIST_8, 5, ...b8('a'), ...b8('k'), ...b8('v')])
add('empty input', [])
// Bytes after the node.
add('trailing bytes after node', [TAGS.LIST_8, 1, ...b8('a'), 0x01, 0x02])
add('trailing node after node', [TAGS.LIST_8, 1, ...b8('a'), TAGS.LIST_8, 1, ...b8('b')])
add('trailing zero', [TAGS.LIST_8, 3, ...b8('a'), ...b8('k'), ...b8('v'), 0])
// Depth: each level is one child list.
for (const depth of [64, 128, 129, 200, 1000]) {
	let node = [TAGS.LIST_8, 1, ...b8('x')]
	for (let i = 0; i < depth; i++) node = [TAGS.LIST_8, 2, ...b8('x'), TAGS.LIST_8, 1, ...node]
	add(`nested ${depth} levels`, node)
}

const show = c => {
	if (c === undefined) return null
	if (Array.isArray(c)) return { children: c.map(node) }
	if (c instanceof Uint8Array) return { bytes: Buffer.from(c).toString('hex') }
	return { text: c }
}
const node = n => ({ tag: n.tag, attrs: Object.entries(n.attrs), content: show(n.content) })
const out = cases.map(({ name, bytes }) => {
	const cursor = { index: 0 }
	try {
		const n = decodeDecompressedBinaryNode(Buffer.from(bytes), opts, cursor)
		// Deep nodes are only counted: serde_json reads at most 128 levels.
		if (name.startsWith('nested ')) {
			let depth = 0
			for (let c = n; Array.isArray(c.content) && c.content.length; c = c.content[0]) depth++
			return { name, hex: Buffer.from(bytes).toString('hex'), expected: { depth, end: cursor.index } }
		}
		return { name, hex: Buffer.from(bytes).toString('hex'), expected: { node: node(n), end: cursor.index } }
	} catch (err) {
		return { name, hex: Buffer.from(bytes).toString('hex'), expected: { error: String(err.message).slice(0, 80) } }
	}
})
console.log('[\n' + out.map(c => JSON.stringify(c)).join(',\n') + '\n]')
