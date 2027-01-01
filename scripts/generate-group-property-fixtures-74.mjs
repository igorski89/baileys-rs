// R33 (#3395, upstream v7.4.0): run upstream's own
// `handleGroupPropertyNotification` (sliced from Socket/messages-recv.ts) on
// the five MEX group property notifications, valid and not, and write the
// `groups.update` it emits, to tests/fixtures/group_properties_74.json.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-group-property-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/group_properties_74.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const recv = await readFile(U + '/Socket/messages-recv.ts', 'utf8')
const i = recv.indexOf('const handleGroupPropertyNotification ='),
	j = recv.indexOf('const handleMessageCappingNotification =', i)
if (i < 0 || j < 0) throw Error('upstream slice not found')
const temp = await mkdtemp(join(tmpdir(), 'baileys-prop-'))
try {
	await writeFile(
		join(temp, 'prop.ts'),
		`import { isJidGroup, jidNormalizedUser } from ${JSON.stringify(U + '/WABinary/index.ts')}
export function make() {
	const events = []
	const ev = { emit: (name, data) => events.push({ name, data: JSON.parse(JSON.stringify(data)) }) }
	const shouldIgnoreJid = () => false
	${recv.slice(i, j)}
	return { handleGroupPropertyNotification, events }
}`
	)
	const { make } = await import(join(temp, 'prop.ts'))
	const ops = [
		'NotificationGroupPropertyUpdate',
		'NotificationGroupHiddenPropertyUpdate',
		'NotificationGroupSafetyCheckPropertyUpdate',
		'NotificationGroupMemberLinkPropertyUpdate',
		'NotificationGroupMemberShareGroupHistoryModePropertyUpdate'
	]
	const properties = [
		{ allow_non_admin_sub_group_creation: true },
		{ allow_non_admin_sub_group_creation: 'true' },
		{ hidden_group: false },
		{ group_safety_check: true },
		{ member_link_mode: 'ALL_MEMBER_LINK' },
		{ member_link_mode: 'ADMIN_LINK' },
		{ member_link_mode: 'OTHER' },
		{ member_share_group_history_mode: 'ALL_MEMBER_SHARE' },
		{ member_share_group_history_mode: 'OTHER' },
		{ member_share_group_history_mode: '' },
		{}
	]
	const payloads = props => [
		{ id: '123@g.us', update_time: '1700000000123', properties: props, updated_by: { id: '300@lid', pn: '300@s.whatsapp.net' } },
		{ id: '123@g.us', update_time: 1700000000999, properties: props, updated_by: { id: '', pn: '' } },
		{ id: '123@g.us', update_time: '0', properties: props },
		{ id: '123@g.us', update_time: 'x', properties: props, updated_by: { id: '300@lid' } },
		{ id: '123@s.whatsapp.net', properties: props },
		{ id: 123, properties: props },
		{ id: '123@g.us' },
		{ id: '123@g.us', properties: 'text' },
		{ id: '123:4@g.us', properties: props }
	]
	const cases = []
	for (const op of ops)
		for (const props of properties)
			for (const payload of payloads(props)) {
				const h = make()
				const data = { xwa2_notify_group_on_prop_change: payload }
				h.handleGroupPropertyNotification(op, data)
				cases.push({ op, data, events: h.events })
			}
	const h = make()
	h.handleGroupPropertyNotification(ops[0], {})
	cases.push({ op: ops[0], data: {}, events: h.events })
	process.stdout.write(JSON.stringify({ cases }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
