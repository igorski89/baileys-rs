// R35 (#3397, upstream v7.4.0): run upstream's own `updateBlockStatus`
// (sliced from Socket/chats.ts) with a fake LID store and known usernames,
// and write the stanza it sends or the error it throws, to
// tests/fixtures/block_status_74.json.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-block-status-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/block_status_74.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const chats = await readFile(U + '/Socket/chats.ts', 'utf8')
const i = chats.indexOf('const updateBlockStatus ='),
	j = chats.indexOf('const getBusinessProfile =', i)
if (i < 0 || j < 0) throw Error('upstream slice not found')
const temp = await mkdtemp(join(tmpdir(), 'baileys-block-'))
try {
	await writeFile(
		join(temp, 'block.ts'),
		`import { Boom } from '@hapi/boom'
import { isHostedLidUser, isHostedPnUser, isLidUser, isPnUser, jidNormalizedUser, S_WHATSAPP_NET } from ${JSON.stringify(U + '/WABinary/index.ts')}
export function make(pns, lids, usernames, sent) {
	const signalRepository = { lidMapping: {
		getPNForLID: async lid => pns[lid] ?? null,
		getLIDForPN: async pn => lids[pn] ?? null
	} }
	const getKnownUsername = jid => usernames[jid]
	const query = async node => { sent.push(node) }
	${chats.slice(i, j)}
	return updateBlockStatus
}`
	)
	const { make } = await import(join(temp, 'block.ts'))
	const pns = { '201@lid': '15550000001@s.whatsapp.net', '203@hosted.lid': '15550000003:2@s.whatsapp.net' }
	const lids = { '15550000001@s.whatsapp.net': '201:4@lid', '15550000004@hosted': '204@hosted.lid' }
	const usernames = { '202@lid': 'someone' }
	const jids = [
		'201@lid', '201:3@lid', '202@lid', '205@lid', '203@hosted.lid', '206@hosted.lid',
		'15550000001@s.whatsapp.net', '15550000001:2@s.whatsapp.net', '15550000001@c.us', '15550000002@s.whatsapp.net',
		'15550000004@hosted', '123-456@g.us', 'garbage', ''
	]
	const cases = []
	for (const jid of jids) {
		for (const action of ['block', 'unblock']) {
			const sent = []
			let error
			try {
				await make(pns, lids, usernames, sent)(jid, action)
			} catch (e) {
				error = { message: e.message, statusCode: e.output?.statusCode }
			}
			cases.push({ jid, action, sent, ...(error && { error }) })
		}
	}
	process.stdout.write(JSON.stringify({ pns, lids, usernames, cases }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
