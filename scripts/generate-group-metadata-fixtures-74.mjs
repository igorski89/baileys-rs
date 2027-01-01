// R33 (#3395, upstream v7.4.0): run upstream's own `extractGroupMetadata` over
// the committed metadata inputs of tests/fixtures/groups.json plus the fields
// #3395 added (linked parent subject, pending join, community counts, member
// link mode, group restrictions, growth lock, participant join time, history
// state and errors), into tests/fixtures/group_metadata_74.json. The old
// generator (generate-group-metadata-fixtures.mjs) runs the 7.3 socket only.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-group-metadata-fixtures-74.mjs <upstream>/packages/baileys/src tests/fixtures/groups.json > tests/fixtures/group_metadata_74.json
import { readFile } from 'node:fs/promises'
const U = process.argv[2]
const { extractGroupMetadata } = await import(U + '/Socket/groups.ts')
const { encodeBinaryNode } = await import(U + '/WABinary/encode.ts')
const { decodeBinaryNode } = await import(U + '/WABinary/decode.ts')
const clean = v =>
	Buffer.isBuffer(v) || v instanceof Uint8Array
		? { type: 'Buffer', data: Buffer.from(v).toString('base64') }
		: Array.isArray(v)
			? v.map(clean)
			: v && typeof v === 'object'
				? Object.fromEntries(
						Object.entries(v)
							.filter(([, v]) => v !== undefined)
							.map(([k, v]) => [k, clean(v)])
					)
				: v
const hex = b => Buffer.from(b).toString('hex')
const n = (tag, attrs = {}, content) => ({ tag, attrs, ...(content === undefined ? {} : { content }) })
const text = (tag, value, attrs = {}) => n(tag, attrs, Buffer.from(value))
const iq = content => n('iq', { type: 'result' }, content)
const committed = JSON.parse(await readFile(process.argv[3], 'utf8'))
const nodes = []
for (const c of committed.metadata) nodes.push(await decodeBinaryNode(Buffer.from(c.wire, 'hex')))
// The fields #3395 reads.
const g = (id, children, attrs = {}) => iq([n('group', { id, subject: 'S', ...attrs }, children)])
nodes.push(
	g('linked', [n('linked_parent', { jid: 'parent@g.us', subject: 'Parent ☕' }), n('membership_approval_request')]),
	g('linked-empty', [n('linked_parent', { jid: '', subject: '' })]),
	g('community', [n('parent', { num_sub_groups: '12', default_membership_approval_mode: 'request_required' })]),
	g('community-open', [n('parent', { num_sub_groups: 'x', default_membership_approval_mode: 'no_approval' })]),
	g('community-bare', [n('parent')]),
	g('flags', [
		'missing_participant_identification',
		'group_join_context',
		'no_frequently_forwarded',
		'allow_non_admin_sub_group_creation',
		'hidden_group',
		'general_chat',
		'auto_add_disabled',
		'group_safety_check'
	].map(tag => n(tag))),
	g('link-admin', [text('member_link_mode', 'admin_link')]),
	g('link-all', [text('member_link_mode', 'all_member_link')]),
	g('link-other', [text('member_link_mode', 'other')]),
	g('growth', [n('growth_locked', { type: 'invite', expiration: '1700000100' })]),
	g('growth-bad', [n('growth_locked', { type: 'invite', expiration: 'x' })]),
	g('growth-no-type', [n('growth_locked', { expiration: '1700000100' })]),
	g('growth-no-expiration', [n('growth_locked', { type: 'invite' })]),
	g('ephemeral-trigger', [n('ephemeral', { expiration: '604800', trigger: '2' })]),
	g('ephemeral-trigger-bad', [n('ephemeral', { expiration: '604800', trigger: 'x' })]),
	g('ephemeral-only-trigger', [n('ephemeral', { trigger: '1' })]),
	g('members', [
		n('participant', { jid: '900@lid', phone_number: '100@s.whatsapp.net', join_time: '1700000000', group_history_sent: 'true' }),
		n('participant', { jid: '200@s.whatsapp.net', lid: '800@lid', error: '403', group_history_sent: 'false', join_time: 'x' }),
		n('participant', { jid: '300@lid', group_history_sent: 'maybe', error: '', join_time: '' }),
		n('participant', { jid: '400@hosted.lid', phone_number: '400@hosted', type: 'admin' }),
		n('participant', { jid: '500@hosted', lid: '500@hosted.lid' })
	])
)
const metadata = []
for (const node of nodes) {
	let expected, error
	try {
		expected = extractGroupMetadata(node)
	} catch (e) {
		error = { message: e.message, status: e.output.statusCode }
	}
	metadata.push({
		wire: hex(encodeBinaryNode(node)),
		expected: JSON.parse(JSON.stringify(clean(expected) ?? null)),
		error: error ?? null
	})
}
process.stdout.write(JSON.stringify({ metadata }, null, 1) + '\n')
