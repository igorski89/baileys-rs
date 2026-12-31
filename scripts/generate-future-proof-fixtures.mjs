// Upstream master #3309 (003ebd41): run the real `normalizeMessageContent`,
// `getContentType`, `isViewOnceContent`, `getUnschedulableReason`,
// `isGroupStatusAddon` and the `limitSharing` content of
// `generateWAMessageContent` on decoded messages, and write
// tests/fixtures/future_proof.json.
// Pinned at 003ebd41: later commits add `forwardedInteractiveA2UiMessage`
// (c97a095e, field 144, not in our schema) and `groupMentionedMessage` in
// the group status check (3616fb1d), which belong to other rounds.
// Run with upstream's tsx from its packages/baileys (node_modules linked):
//   tsx scripts/generate-future-proof-fixtures.mjs <upstream at 003ebd41>/packages/baileys/src > tests/fixtures/future_proof.json
const U = process.argv[2]
const { proto } = await import(U + '/../WAProto/index.js')
const messages = await import(U + '/Utils/messages.ts')
const fp = await import(U + '/Utils/future-proof-message.ts')
const scheduled = await import(U + '/Utils/scheduled-messages.ts')
const status = await import(U + '/Utils/group-status.ts')
const hex = b => Buffer.from(b).toString('hex')
// In the order of upstream's getFutureProofMessage.
const WRAPPERS = ['ephemeralMessage', 'viewOnceMessage', 'documentWithCaptionMessage', 'viewOnceMessageV2', 'viewOnceMessageV2Extension', 'editedMessage', 'groupMentionedMessage', 'botInvokeMessage', 'lottieStickerMessage', 'associatedChildMessage', 'pollCreationOptionImageMessage', 'pollCreationMessageV4', 'groupStatusMessage', 'groupStatusMessageV2', 'limitSharingMessage', 'questionMessage', 'botForwardedMessage', 'questionReplyMessage', 'newsletterAdminProfileMessage', 'spoilerMessage', 'newsletterAdminProfileStatusMessage', 'newsletterScheduledMessage', 'acp2SettingMessage', 'audioStickerMessage', 'botGroupParticipantMessage', 'audioStickerPackMessage']
// Future-proof fields upstream does not unwrap.
const OTHERS = ['eventCoverImage', 'statusMentionMessage', 'groupStatusMentionMessage', 'statusAddYours', 'botTaskMessage', 'botPlatformRegistrationSuccessMessage']
const wrap = (w, message) => ({ [w]: message === undefined ? {} : { message } })
const inputs = []
const add = (label, object) => inputs.push([label, object])
const text = t => ({ conversation: t })
const viewOnce = kind => ({ [kind]: { viewOnce: true } })
for (const w of [...WRAPPERS, ...OTHERS]) {
	add(`${w} text`, wrap(w, text(w)))
	add(`${w} empty`, wrap(w))
	add(`${w} view once image`, wrap(w, viewOnce('imageMessage')))
	add(`${w} view once wrapper`, wrap(w, { viewOnceMessage: { message: { imageMessage: {} } } }))
	add(`${w} device sent`, { ...wrap(w), deviceSentMessage: { message: viewOnce('videoMessage') } })
	add(`${w} limit sharing`, wrap(w, { protocolMessage: { type: 27, limitSharing: { sharingLimited: true } } }))
}
for (const a of WRAPPERS) for (const b of WRAPPERS) if (a !== b) add(`${a}+${b}`, { ...wrap(a, text(a)), ...wrap(b, text(b)) })
for (let depth = 1; depth <= 8; depth++) {
	for (const inner of [text('deep'), viewOnce('imageMessage'), viewOnce('audioMessage'), { viewOnceMessageV2: { message: { videoMessage: {} } } }]) {
		let m = inner
		for (let i = 0; i < depth; i++) m = wrap(WRAPPERS[(i * 7) % WRAPPERS.length], m)
		add(`depth ${depth} ${Object.keys(inner)[0]}`, m)
	}
}
for (const kind of ['imageMessage', 'videoMessage', 'audioMessage', 'ptvMessage', 'stickerMessage']) {
	add(`${kind} view once`, viewOnce(kind))
	add(`${kind} plain`, { [kind]: {} })
	add(`ephemeral ${kind} view once`, wrap('ephemeralMessage', viewOnce(kind)))
}
add('device sent view once', { deviceSentMessage: { message: { viewOnceMessageV2: { message: { imageMessage: {} } } } } })
add('device sent deep', { deviceSentMessage: { message: wrap('spoilerMessage', viewOnce('imageMessage')) } })
add('wrapper beats device sent', { ...wrap('ephemeralMessage', text('a')), deviceSentMessage: { message: viewOnce('imageMessage') } })
add('fast ratchet then text', { fastRatchetKeySenderKeyDistributionMessage: { groupId: 'g' }, extendedTextMessage: { text: 'x' } })
add('fast ratchet alone', { fastRatchetKeySenderKeyDistributionMessage: { groupId: 'g' } })
add('sender key then image', { senderKeyDistributionMessage: { groupId: 'g' }, imageMessage: {} })
add('context then text', { messageContextInfo: {}, extendedTextMessage: { text: 'x' } })
add('call alone', { call: {} })
add('empty', {})
add('text', text('x'))
add('protocol', { protocolMessage: { type: 0 } })
add('reaction', { reactionMessage: { text: '+' } })
add('image and video', { imageMessage: {}, videoMessage: {} })
add('two view once flags', { imageMessage: { viewOnce: false }, videoMessage: { viewOnce: true } })
const cases = []
for (const [label, object] of inputs) {
	const bytes = proto.Message.encode(proto.Message.fromObject(object)).finish()
	const message = proto.Message.decode(bytes)
	const normalized = messages.normalizeMessageContent(message)
	cases.push({
		label,
		message: hex(bytes),
		normalized: normalized ? hex(proto.Message.encode(normalized).finish()) : null,
		contentType: messages.getContentType(message) ?? null,
		normalizedContentType: normalized ? (messages.getContentType(normalized) ?? null) : null,
		viewOnce: fp.isViewOnceContent(message),
		unschedulable: scheduled.getUnschedulableReason(message) ?? null,
		groupStatusAddon: status.isGroupStatusAddon(message)
	})
}
// limitSharing content, with the clock fixed.
const realNow = Date.now
Date.now = () => 1700000000123
const limitSharing = []
for (const value of [true, false]) {
	const m = await messages.generateWAMessageContent({ limitSharing: value }, {})
	limitSharing.push({ limitSharing: value, message: hex(proto.Message.encode(m).finish()) })
}
Date.now = realNow
console.log(JSON.stringify({ upstream: '003ebd41', cases, limitSharing }, null, 1))
