// R33 (#3395, upstream v7.4.0): run upstream's own `processMessage`
// (Utils/process-message.ts) on group stub messages: participant changes
// that name us by number or LID (`participantsIncludesMe`, a pending join
// skipped) and join requests whose applicant JSON carries #3395's username,
// parent group and system-message fields. Writes the events it emits.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-group-stub-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/group_stubs_74.json
const U = process.argv[2]
const { default: processMessage } = await import(U + '/Utils/process-message.ts')
const { proto } = await import(U + '/../node_modules/protococktail/index.js')
const T = proto.WebMessageInfo.StubType
const me = { id: '100:7@s.whatsapp.net', lid: '900:7@lid' }
const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, child() { return logger } }
const j = v => JSON.stringify(v)
const members = [
	{ id: '900@lid', phoneNumber: '100@s.whatsapp.net' },
	{ id: '100@s.whatsapp.net' },
	{ id: '100@s.whatsapp.net', joinRequestPending: true },
	{ id: '900@lid' },
	{ id: '555@s.whatsapp.net', lid: '900@lid' },
	{ id: '900@lid', joinRequestPending: true },
	{ id: '900@s.whatsapp.net' },
	{ id: '100@lid' },
	{ id: '555@lid', phoneNumber: '555@s.whatsapp.net' },
	{ id: '100@hosted' }
]
const cases = []
const stub = (type, params, participant = '300@lid') => ({
	key: { remoteJid: 'group@g.us', fromMe: false, id: 'S' + cases.length, participant },
	participant,
	messageTimestamp: 1700000000,
	messageStubType: type,
	messageStubParameters: params
})
const inputs = []
for (const type of [T.GROUP_PARTICIPANT_ADD, T.GROUP_PARTICIPANT_REMOVE, T.GROUP_PARTICIPANT_LEAVE, T.GROUP_PARTICIPANT_PROMOTE])
	for (const m of members) inputs.push({ me, message: stub(type, [j(m)]) })
inputs.push({ me: { id: me.id }, message: stub(T.GROUP_PARTICIPANT_REMOVE, [j({ id: '900@lid' })]) })
inputs.push({ me, message: stub(T.GROUP_PARTICIPANT_REMOVE, ['null']) })
const applicants = [
	{ lid: '500@lid', pn: '500@s.whatsapp.net', username: 'carol', parentGroupJid: 'parent@g.us', suppressSystemMessage: true },
	{ lid: '501@lid', suppressSystemMessage: false },
	{ lid: '502@lid', pn: '502@s.whatsapp.net' }
]
for (const a of applicants) {
	inputs.push({ me, message: stub(T.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD, [j(a), 'created', 'invite_link']) })
	inputs.push({ me, message: stub(T.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD, [j(a), 'revoked']) })
}
for (const { me, message } of inputs) {
	const events = []
	const ev = { emit: (name, data) => events.push({ name, data: JSON.parse(JSON.stringify(data)) }) }
	let error
	try {
		await processMessage(proto.WebMessageInfo.fromObject(message), {
			ev,
			creds: { me, accountSettings: { unarchiveChats: false } },
			keyStore: { get: async () => ({}), set: async () => {} },
			logger,
			options: {},
			shouldProcessHistoryMsg: false,
			signalRepository: {},
			getMessage: async () => undefined
		})
	} catch (e) {
		error = e.message
	}
	cases.push({ me, message, events, error: error ?? null })
}
process.stdout.write(JSON.stringify({ cases }, null, 1) + '\n')
