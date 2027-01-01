// R34 (#3394, upstream v7.4.0, 84a611a9 with c09f9a35): run upstream's own
// `NotificationCommunityOwnerUpdate` branch (sliced from
// Socket/messages-recv.ts, with Utils/community.ts's `communityOwnerUpdate`)
// on owner-change MEX notifications, valid and not, and write the events it
// emits, to tests/fixtures/community_owner_74.json. A field set to
// `undefined` is written as `{"$undefined": true}`, since JSON drops it.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-community-owner-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/community_owner_74.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const recv = await readFile(U + '/Socket/messages-recv.ts', 'utf8')
const i = recv.indexOf("case 'NotificationCommunityOwnerUpdate': {"),
	j = recv.indexOf("case 'NotificationGroupMemberLinkPropertyUpdate':", i)
if (i < 0 || j < 0) throw Error('upstream slice not found')
const temp = await mkdtemp(join(tmpdir(), 'baileys-owner-'))
try {
	await writeFile(
		join(temp, 'owner.ts'),
		`import { communityOwnerUpdate } from ${JSON.stringify(U + '/Utils/community.ts')}
const keep = value => JSON.parse(JSON.stringify(value, (k, v) => (v === undefined ? { $undefined: true } : v)))
export function run(operation, data, ignored) {
	const events = []
	const ev = { emit: (name, value) => events.push({ name, data: keep(value) }) }
	const shouldIgnoreJid = jid => jid === ignored
	switch (operation) {
		${recv.slice(i, j)}
	}
	return events
}`
	)
	const { run } = await import(join(temp, 'owner.ts'))
	const roles = [
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '201@lid' } }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '201:3@lid' } }],
		[{ new_role: 'SUPERADMIN_MEMBER', user_jid: '15550000001@s.whatsapp.net' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '' }, user_jid: '15550000001@c.us' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '201@lid' }, user_jid: '15550000001@s.whatsapp.net' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: 5 }, user_jid: '15550000001@s.whatsapp.net' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: null, user_jid: '201@lid' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: 'x', user_jid: '201@lid' }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '0201@lid' } }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '1@hosted.lid' } }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '120363000000000001@g.us' } }],
		[{ new_role: 'SUPERADMIN_MEMBER' }],
		[{ new_role: 'ADMIN_MEMBER', user: { jid: '201@lid' } }],
		[{ new_role: 'superadmin_member', user: { jid: '201@lid' } }],
		[{ user: { jid: '201@lid' } }],
		[{ new_role: 'ADMIN_MEMBER', user: { jid: '202@lid' } }, { new_role: 'SUPERADMIN_MEMBER', user: { jid: '201@lid' } }],
		[{ new_role: 'SUPERADMIN_MEMBER', user: { jid: '201@lid' } }, { new_role: 'ADMIN_MEMBER', user: { jid: '202@lid' } }],
		[],
		[null],
		[7],
		'text',
		{ 0: { new_role: 'SUPERADMIN_MEMBER', user: { jid: '201@lid' } } },
		undefined
	]
	const bys = [
		{ id: '202@lid', pn: '15550000002@s.whatsapp.net' },
		{ id: '202:4@lid', pn: '15550000002:4@s.whatsapp.net' },
		{ id: '', pn: '' },
		{ id: 'bad', pn: '15550000002@c.us' },
		{ pn: '15550000002@s.whatsapp.net' },
		{ id: 202 },
		null,
		'text',
		undefined
	]
	const ids = ['120363000000000001@g.us', '123-456@g.us', '0123@g.us', '123-@g.us', '123-456-7@g.us', 'x@g.us', '123@s.whatsapp.net', '123:1@g.us', 123, '', undefined]
	const times = ['1700000000123', 1700000000999, '1700000000', '0', 0, -5, '1.5', 1.5, 'x', '', '0x10', ' 42 ', 9007199254740993, undefined, null, true]
	const cases = []
	const add = (data, ignored) => cases.push({ op: 'NotificationCommunityOwnerUpdate', data, ignored: ignored ?? null, events: run('NotificationCommunityOwnerUpdate', data, ignored) })
	const payload = (over = {}) => ({ id: '120363000000000001@g.us', update_time: '1700000000123', updated_by: bys[0], role_updates: roles[0], ...over })
	for (const role_updates of roles) add({ xwa2_notify_group_on_participants_roles_change: payload({ role_updates }) })
	for (const updated_by of bys) add({ xwa2_notify_group_on_participants_roles_change: payload({ updated_by }) })
	for (const id of ids) add({ xwa2_notify_group_on_participants_roles_change: payload({ id }) })
	for (const update_time of times) add({ xwa2_notify_group_on_participants_roles_change: payload({ update_time }) })
	add({ xwa2_notify_group_on_participants_roles_change: payload() }, '120363000000000001@g.us')
	add({ xwa2_notify_group_on_participants_roles_change: payload() }, '120363000000000002@g.us')
	add({ xwa2_notify_group_on_participants_roles_change: null })
	add({ xwa2_notify_group_on_participants_roles_change: 'text' })
	add({ other: payload() })
	add({})
	process.stdout.write(JSON.stringify({ cases }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
