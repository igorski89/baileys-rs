// Recompute relay.json's `classifications` outputs (stanza type, enc media type,
// normalized content, hidden-on-decrypt-fail) with upstream's own functions, on the
// 7.4 layout (packages/baileys, protococktail). The inputs stay the fixture's wires.
// The fanout, reporting and identity parts still come from generate-relay-fixtures.mjs,
// which needs the 7.3 layout.
//
// Usage (tsx from upstream's node_modules; the upstream tree is modified: a probe file is
// written into src/Socket, so use a scratch worktree):
//   <upstream>/node_modules/.bin/tsx scripts/generate-relay-classifications.mjs <upstream>/packages/baileys [out.json]
import { readFile, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
const upstream = resolve(process.argv[2])
const out = process.argv[3] ?? 'tests/fixtures/relay.json'
const send = await readFile(join(upstream, 'src/Socket/messages-send.ts'), 'utf8')
const top = send.slice(0, send.indexOf('export const makeMessagesSocket'))
const start = send.indexOf('\tconst getMessageType = (message: proto.IMessage) => {')
const end = send.indexOf('\n\t}\n', start) + 4
if (start < 0 || end < start) throw new Error('getMessageType not found')
// Before #3313 (dbc03174) the stanza type read the socket's own `getMediaType`; since
// then it reads `getEncMediaType`, the function behind `<enc mediatype>`.
const mediaStart = send.indexOf('\tconst getMediaType = (message: proto.IMessage) => {')
const media = mediaStart < 0 ? 'const getMediaType = getEncMediaType\n' : send.slice(mediaStart, send.indexOf('\n\t}\n', mediaStart) + 4)
const probe = join(upstream, 'src/Socket/__relay_classify_probe.ts')
await writeFile(probe, top + (send.slice(start, end) + media).replace(/^\t/gm, '') + '\nexport { getMessageType, getMediaType, shouldHideDecryptFail, normalizeMessageContent, proto }\n')
const h = await import(pathToFileURL(probe).href)
const { proto } = h
// Optional on older trees: the stanza `<meta>` upstream derives from the message.
const addon = await import(pathToFileURL(join(upstream, 'src/Utils/message-addon-send.ts')).href).catch(() => null)
const history = await import(pathToFileURL(join(upstream, 'src/Utils/group-history.ts')).href).catch(() => null)
const meta = m => {
	if (!addon?.getAddonMetaAttrs) return undefined
	return history?.getPollAddOptionMetaNode?.(m)?.attrs ?? addon.getAddonMetaAttrs(m) ?? null
}
const hex = b => Buffer.from(b).toString('hex')
const fixture = JSON.parse(await readFile(out, 'utf8'))
// Inputs added in R24 (after the 7.3-layout generator's list), so #3313's types have rows.
const image = { imageMessage: {} }
let deep = image
for (let i = 0; i < 11; i++) deep = { ephemeralMessage: { message: deep } }
const added = [
	...[4, 5].map(secretEncType => ({ secretEncryptedMessage: { secretEncType } })),
	{ eventInviteMessage: {} }, { ptvMessage: {} }, { instantImageMessage: {} }, { instantVideoMessage: {} },
	{ lottieStickerMessage: { message: { stickerMessage: {} } } }, { musicMessage: {} },
	{ locationMessage: { isLive: true } }, { locationMessage: { isLive: false } },
	...['https://example.com', '', ' ', '\uFEFF', '\u00A0', '\u2028x'].map(matchedText => ({ extendedTextMessage: { text: 'see https://example.com', matchedText } })),
	{ extendedTextMessage: { text: 'no preview' } },
	{ deviceSentMessage: { destinationJid: '200@s.whatsapp.net', message: image } },
	{ groupMentionedMessage: { message: image } }, { spoilerMessage: { message: image } }, { botInvokeMessage: { message: image } },
	{ questionMessage: { message: image } }, { questionReplyMessage: { message: { videoMessage: {} } } },
	deep, { eventMessage: { name: 'e' } },
	{ encCommentMessage: { targetMessageKey: { id: 'A1', participant: '900@lid' } } },
	{ encCommentMessage: { targetMessageKey: { id: 'A1', participant: '100@s.whatsapp.net' } } },
	{ protocolMessage: { type: 34 } }, { conditionalRevealMessage: {} }
]
const have = new Set(fixture.classifications.map(c => c.wire))
for (const m of added) {
	const wire = hex(proto.Message.encode(proto.Message.fromObject(m)).finish())
	if (!have.has(wire)) fixture.classifications.push({ wire }), have.add(wire)
}
fixture.classifications = fixture.classifications.map(c => {
	const m = c.wire != null ? proto.Message.decode(Buffer.from(c.wire, 'hex')) : null
	const n = h.normalizeMessageContent(m)
	return {
		wire: c.wire,
		messageType: h.getMessageType(m),
		mediaType: (m && h.getMediaType(m)) || '',
		normalized: n ? hex(proto.Message.encode(n).finish()) : null,
		hidden: !!m && !!h.shouldHideDecryptFail(m),
		...(meta(m) === undefined ? {} : { meta: meta(m) })
	}
})
await writeFile(out, JSON.stringify(fixture, null, 2) + '\n')
console.log(`Recomputed ${fixture.classifications.length} classifications from upstream`)
