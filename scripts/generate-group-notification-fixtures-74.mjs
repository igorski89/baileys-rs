// R33 (#3395, upstream v7.4.0): run upstream's own `w:gp2` path
// (processGroupNotification, handleGroupNotification, appendNotification and
// sameAddress, sliced from Socket/messages-recv.ts; every helper they call is
// upstream's own module) over the committed `w:gp2` inputs of
// tests/fixtures/notifications.json plus the actions #3395 added and
// notifications with several actions, into tests/fixtures/group_notifications.json.
// Socket state the path calls is recorded in order: learned pairs and
// usernames, events, key rotations, upserts (with the runtime key) and warnings.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-group-notification-fixtures-74.mjs <upstream>/packages/baileys/src tests/fixtures/notifications.json > tests/fixtures/group_notifications.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const recv = await readFile(U + '/Socket/messages-recv.ts', 'utf8')
const cut = (s, a, b) => {
	const i = s.indexOf(a),
		j = s.indexOf(b, i)
	if (i < 0 || j < 0) throw Error('upstream slice not found: ' + a)
	return s.slice(i, j)
}
const same = cut(recv, 'const sameAddress =', '\n') + '\n'
const group = cut(recv, 'const handleGroupNotification =', 'const dropDeviceLists =')
const append = cut(recv, 'const appendNotification =', 'const handleNotification =')
const temp = await mkdtemp(join(tmpdir(), 'baileys-gp2-'))
try {
	const source = `
import { proto } from ${JSON.stringify(U + '/../node_modules/protococktail/index.js')}
import { getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildren, getBinaryNodeChildString, areJidsSameUser, isJidGroup, jidNormalizedUser } from ${JSON.stringify(U + '/WABinary/index.ts')}
import { addLIDMapping, collectGroupMetadataLidMappings, extractGroupMetadata, getParticipantUsernames, isLidJid, isPnJid } from ${JSON.stringify(U + '/Socket/groups.ts')}
import { extractAddressingContext } from ${JSON.stringify(U + '/Utils/decode-wa-message.ts')}
import { getGroupMetadataUsernames, getMessageKeyUsernames } from ${JSON.stringify(U + '/Utils/username.ts')}
import { describeError } from ${JSON.stringify(U + '/Utils/describe-error.ts')}
const WAMessageStubType = proto.WebMessageInfo.StubType
export function make(me) {
	const log = []
	const record = (kind, data) => log.push({ kind, data: JSON.parse(JSON.stringify(data ?? null)) })
	const authState = { creds: { me } }
	const ev = { emit: (name, data) => record('event', { name, data }) }
	const shouldIgnoreJid = () => false
	const getFirstSync = () => ({ addChats: chats => record('first-sync', chats) })
	const learnUsernames = (updates, timestamp) => record('usernames', updates)
	const learnLIDMappings = async pairs => record('pairs', pairs)
	const rotateGroupKeyAfterChange = async (node, child) => record('rotate', child.tag)
	const upsertInboundMessage = async (m, kind) =>
		record('upsert', { kind, wire: Buffer.from(proto.WebMessageInfo.encode(m).finish()).toString('hex'), key: m.key })
	const logger = { warn: (o, m) => record('warn', m), debug() {}, info() {}, error() {}, trace() {} }
	${same}
	${group}
	${append}
	return { processGroupNotification, log }
}
`
	await writeFile(join(temp, 'gp2.ts'), source)
	const { make } = await import(join(temp, 'gp2.ts'))
	const committed = JSON.parse(await readFile(process.argv[3], 'utf8'))
	const unwire = n => ({
		tag: n.tag,
		attrs: { ...n.attrs },
		...(n.content === undefined
			? {}
			: {
					content: Array.isArray(n.content)
						? n.content.map(unwire)
						: n.content && n.content.type === 'Buffer'
							? Buffer.from(n.content.data, 'base64')
							: n.content
				})
	})
	const wire = n => ({
		tag: n.tag,
		attrs: n.attrs,
		...(n.content === undefined
			? {}
			: {
					content: Array.isArray(n.content)
						? n.content.map(wire)
						: Buffer.isBuffer(n.content)
							? { type: 'Buffer', data: n.content.toString('base64') }
							: n.content
				})
	})
	const me = { id: '100:7@s.whatsapp.net', lid: '900:7@lid' }
	const node = (tag, attrs = {}, content) => ({ tag, attrs, ...(content === undefined ? {} : { content }) })
	const inputs = committed.cases.filter(c => c.node.attrs.type === 'w:gp2').map(c => unwire(c.node))
	const root = (attrs, children) =>
		node('notification', { id: 'M1', from: 'group@g.us', type: 'w:gp2', t: '1700000100', ...attrs }, children)
	const actor = { participant: '300@lid', participant_pn: '300@s.whatsapp.net', participant_username: 'alice', notify: 'Alice' }
	const p = attrs => node('participant', attrs)
	const u = attrs => node('requested_user', attrs)
	const g = (attrs, children) => node('group', attrs, children)
	const actions = [
		node('delete', { reason: 'admin' }),
		node('delete', {}),
		node('reports', {}),
		node('revoke', {}, [p({ jid: '400@lid', expiration: '1700000200' }), p({ jid: '401@lid' }), p({ expiration: '1' })]),
		node('link', { link_type: 'parent_group' }, [g({ jid: 'parent@g.us', subject: 'Parent', s_t: '1700000001' })]),
		node('link', { link_type: 'sub_group' }, [g({ jid: 'sub@g.us', subject: 'Sub' }, [node('hidden_group')]), g({ jid: 'sub2@g.us' }), g({ jid: 'bad' })]),
		node('link', { link_type: 'sibling_group' }, [g({ jid: 'sib@g.us', s_t: 'x' })]),
		node('link', { link_type: 'other' }, [g({ jid: 'x@g.us' })]),
		node('link', { link_type: 'parent_group' }, []),
		node('unlink', { unlink_type: 'parent_group', unlink_reason: 'delete_parent' }),
		node('unlink', { unlink_type: 'sub_group' }, [g({ jid: 'sub@g.us', subject: 'Sub' }, [node('hidden_group')])]),
		node('no_frequently_forwarded'),
		node('frequently_forwarded_ok'),
		node('allow_non_admin_sub_group_creation'),
		node('not_allow_non_admin_sub_group_creation'),
		node('growth_locked', { type: 'invite', expiration: '1700000300' }),
		node('growth_locked', { type: 'invite' }),
		node('growth_locked', { type: 'invite', expiration: 'x' }),
		node('growth_unlocked'),
		node('auto_add_disabled'),
		node('group_safety_check'),
		node('missing_participant_identification'),
		node('groups_dirty', {}, [g({ jid: 'a@g.us' }), g({ jid: 'a@g.us' }), g({ jid: 'b@g.us' }), g({ jid: 'c@s.whatsapp.net' }), g({})]),
		node('groups_dirty', {}, [g({ jid: 'x@lid' })]),
		node('ephemeral', { expiration: '604800', trigger: '2' }),
		node('ephemeral', { expiration: '604800', trigger: 'x' }),
		node('not_ephemeral', { trigger: '1' }),
		node('linked_group_promote', { jid: 'sub@g.us' }, [p({ jid: '400@lid', phone_number: '400@s.whatsapp.net', type: 'admin' })]),
		node('linked_group_demote', {}, [p({ jid: '401@s.whatsapp.net', lid: '401@lid', username: 'bob' })]),
		node('linked_group_promote', { jid: 'sub@g.us' }, []),
		node('add', { reason: 'invite' }, [p({ jid: '400@lid', phone_number: '400@s.whatsapp.net', join_time: '1700000000', group_history_sent_state: 'sent' }), p({})]),
		node('add', { reason: 'linked_group_join' }, [p({ jid: '402@lid', join_time: 'x' })]),
		node('remove', {}, [p({ jid: '300@s.whatsapp.net' })]),
		node('remove', {}, [p({ jid: '400@lid', lid: '300@lid' })]),
		node('remove', {}, [p({ jid: '300@lid' }), p({ jid: '400@lid' })]),
		node('remove', {}, [p({ jid: '400@s.whatsapp.net', lid: '300@lid' })]),
		node('modify', { reason: 'x' }, [p({ jid: '400@lid', phone_number: '401@s.whatsapp.net', type: 'admin' })]),
		node('subject', { subject: 'New', s_o: '300@lid', s_o_pn: '300@s.whatsapp.net', s_o_username: 'alice', s_t: '1700000050' }),
		node('subject', { subject: 'New', s_t: '1700000050' }),
		node('subject', { subject: 'New', s_o: '300@lid' }),
		node('subject', { subject: 'New', s_t: '1700000050', s_o_pn: '300@s.whatsapp.net', s_o_username: 'alice' }),
		node('description', { id: 'D1' }, [node('body', {}, Buffer.from('Body'))]),
		node('description', { id: 'D2' }, [node('delete')]),
		node('description', {}, [node('body', {}, Buffer.from('No id'))]),
		node('locked', { threshold: '5' }),
		node('unlocked', {}),
		node('membership_approval_mode', { triggered: 'community' }, [node('group_join', { state: 'on' })]),
		node('membership_approval_mode', { triggered: 'x' }),
		node('membership_approval_request', { request_method: 'invite_link', parent_group_jid: 'parent@g.us' }),
		node('membership_approval_request', {}),
		node('created_membership_requests', { request_method: 'invite_link', parent_group_jid: 'parent@g.us', suppress_sys_msg: 'true' }, [
			u({ jid: '500@lid', phone_number: '500@s.whatsapp.net', username: 'carol' }),
			u({ jid: '501@lid' }),
			u({ phone_number: '502@s.whatsapp.net' })
		]),
		node('created_membership_requests', { request_method: 'non_admin_add' }, [p({ jid: '503@lid', phone_number: '503@s.whatsapp.net' })]),
		node('created_membership_requests', { suppress_sys_msg: 'false' }),
		node('created_membership_requests', {}, [node('other')]),
		node('revoked_membership_requests', {}, [p({ jid: '300@lid' }), p({ jid: '504@lid', phone_number: '504@s.whatsapp.net' })]),
		node('revoked_membership_requests', {}, [p({ jid: '505@lid', phone_number: '300@s.whatsapp.net' })]),
		node('revoked_membership_requests', {}, [u({ jid: '300@lid' })]),
		node('suspended'),
		node('allow_admin_reports')
	]
	const roots = [
		actor,
		{},
		{ participant: '300@s.whatsapp.net', participant_lid: '300@lid' },
		{ participant: '', participant_pn: '', participant_username: '' },
		{ participant: '900:7@lid', participant_pn: '100:7@s.whatsapp.net' },
		{ participant: '900@lid', addressing_mode: 'lid', participant_pn: '100@s.whatsapp.net' },
		{ participant: '100:3@s.whatsapp.net', participant_lid: '900@lid', addressing_mode: 'pn' },
		// an author whose other address is our LID, and addresses that share
		// digits with ours across kinds
		{ participant: '555@s.whatsapp.net', participant_lid: '900@lid', addressing_mode: 'pn' },
		{ participant: '100@lid' },
		{ participant: '900@s.whatsapp.net', participant_pn: '555@s.whatsapp.net' }
	]
	for (const attrs of roots) for (const child of actions) inputs.push(root(attrs, [child]))
	// Several actions in one notification: in order, each with its own stubs, and a
	// malformed one does not discard its siblings.
	const created = node('create', {}, [g({ id: 'group', subject: 'G', creator: '300@lid' }, [p({ jid: '300@lid', phone_number: '300@s.whatsapp.net' })])])
	const multi = [
		[node('add', {}, [p({ jid: '400@lid' })]), node('promote', {}, [p({ jid: '400@lid' })]), node('subject', { subject: 'S', s_t: '1' })],
		[node('create', {}, []), node('add', {}, [p({ jid: '401@lid', phone_number: '401@s.whatsapp.net' })])],
		[created, node('ephemeral', { expiration: '86400' })],
		[
			node('created_membership_requests', { request_method: 'invite_link' }, [u({ jid: '500@lid' }), u({ jid: '501@lid' })]),
			node('remove', {}, [p({ jid: '400@lid' })])
		],
		[node('reports'), node('delete'), node('locked', { threshold: '1' })],
		[node('not_ephemeral'), node('unknown'), node('invite', { code: 'C' })],
		[]
	]
	for (const attrs of [actor, {}, { participant: '900:7@lid', participant_pn: '100:7@s.whatsapp.net' }])
		for (const children of multi) inputs.push(root(attrs, children))
	const cases = []
	for (const n of inputs) {
		const h = make(me)
		let error
		try {
			await h.processGroupNotification(n)
		} catch (e) {
			error = e.message
		}
		cases.push({ node: wire(n), log: h.log, error: error !== undefined })
	}
	process.stdout.write(JSON.stringify({ me, cases }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
