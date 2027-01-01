// R34 (#3394, upstream v7.4.0, e7499287 with c005143b): run upstream's own
// `processSyncAction` on `userStatusMute` actions, with the aliases that
// upstream's own `statusMuteAliases` (sliced from Socket/chats.ts) reads from
// a fake LID store, batch by batch as `emitAppStateMutations` does, and its
// own `chatModificationToAppPatch` on `{ statusMute }`. Writes
// tests/fixtures/status_mute_74.json.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-status-mute-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/status_mute_74.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const chats = await readFile(U + '/Socket/chats.ts', 'utf8')
const i = chats.indexOf('const statusMuteAliases ='),
	j = chats.indexOf('const firstSync =', i)
if (i < 0 || j < 0) throw Error('upstream slice not found')
const temp = await mkdtemp(join(tmpdir(), 'baileys-status-mute-'))
try {
	await writeFile(
		join(temp, 'aliases.ts'),
		`import { isPnUser, isLidUser, jidNormalizedUser } from ${JSON.stringify(U + '/WABinary/index.ts')}
import { normalizeUserJid } from ${JSON.stringify(U + '/Utils/user-jid.ts')}
export function make(signalRepository, logger) {
	${chats.slice(i, j)}
	return statusMuteAliases
}`
	)
	const { make } = await import(join(temp, 'aliases.ts'))
	const cu = await import(U + '/Utils/chat-utils.ts')
	const { proto } = await import(U + '/../node_modules/protococktail/index.js')
	const me = { id: '100@s.whatsapp.net', lid: '101@lid', name: 'Me' }
	// the fake store: PN user -> LID user
	const pairs = { '15550000001': '201', '15550000002': '202' }
	const store = (fail, calls) => ({
		lidMapping: {
			getLIDsForPNs: async (pns, opts) => {
				calls.push({ fn: 'getLIDsForPNs', jids: pns, useUSync: opts?.useUSync })
				if (fail) throw Error('store down')
				return pns.flatMap(pn => {
					const user = pn.split('@')[0]
					return pairs[user] ? [{ pn, lid: pairs[user] + '@lid' }] : []
				})
			},
			getPNsForLIDs: async lids => {
				calls.push({ fn: 'getPNsForLIDs', jids: lids })
				if (fail) throw Error('store down')
				return lids.flatMap(lid => {
					const user = lid.split('@')[0]
					const pn = Object.keys(pairs).find(k => pairs[k] === user)
					return pn ? [{ pn: pn + '@s.whatsapp.net', lid }] : []
				})
			}
		}
	})
	const mutation = (index, value, operation = 0) => ({
		index,
		operation,
		syncAction: {
			value: proto.SyncActionValue.decode(proto.SyncActionValue.encode(proto.SyncActionValue.fromObject(value)).finish())
		}
	})
	const mute = muted => ({ userStatusMuteAction: muted === undefined ? {} : { muted } })
	const posters = [
		'15550000001@s.whatsapp.net',
		'15550000001:3@s.whatsapp.net',
		'15550000001@c.us',
		'15550000003@s.whatsapp.net',
		'201@lid',
		'201:2@lid',
		'209@lid',
		'120363000000000001@g.us',
		'123-456@g.us',
		'x@g.us',
		'015550000001@s.whatsapp.net',
		'0@lid',
		'abc@s.whatsapp.net',
		'1@hosted',
		'1@hosted.lid',
		'status@broadcast',
		'1@broadcast',
		'1@newsletter',
		'15550000001@s.whatsapp.net ',
		'15550000001:x@s.whatsapp.net',
		'15550000001:@lid',
		''
	]
	const batches = []
	for (const poster of posters) for (const muted of [true, false]) batches.push([mutation(['userStatusMute', poster], mute(muted))])
	batches.push([mutation(['userStatusMute', '15550000001@s.whatsapp.net'], mute(undefined))])
	batches.push([mutation(['userStatusMute', '15550000001@s.whatsapp.net'], {})])
	batches.push([mutation(['userStatusMute', '15550000001@s.whatsapp.net'], mute(true), 1)])
	batches.push([mutation(['userStatusMute'], mute(true))])
	// the branch comes before the chat mute one
	batches.push([
		mutation(['userStatusMute', '15550000001@s.whatsapp.net'], { ...mute(true), muteAction: { muted: true, muteEndTimestamp: 5 } })
	])
	batches.push([mutation(['mute', '15550000001@s.whatsapp.net'], mute(true))])
	// one lookup for the whole batch, at the first status mute, including later ones
	batches.push([
		mutation(['mute', '15550000002@s.whatsapp.net'], { muteAction: { muted: true, muteEndTimestamp: 7 } }),
		mutation(['userStatusMute', '15550000001@s.whatsapp.net'], mute(true)),
		mutation(['userStatusMute', '202@lid'], mute(false)),
		mutation(['userStatusMute', '15550000002:1@s.whatsapp.net'], mute(true)),
		mutation(['userStatusMute', '120363000000000001@g.us'], mute(true)),
		mutation(['userStatusMute', '209@lid'], mute(undefined))
	])
	batches.push([
		mutation(['userStatusMute', '201@lid'], mute(true)),
		mutation(['userStatusMute', '201@lid'], mute(false))
	])
	const logger = { debug() {}, trace() {}, info() {}, warn() {}, error() {}, child() { return logger }, level: 'silent' }
	const cases = []
	for (const fail of [false, true])
		for (const batch of batches) {
			const calls = [],
				events = []
			const warnings = []
			const log = { ...logger, warn: (...a) => warnings.push(a.map(String).join(' ')) }
			const aliasesFor = make(store(fail, calls), log)
			const ev = { emit: (event, data) => events.push({ event, data: JSON.parse(JSON.stringify(data)) }) }
			// emitAppStateMutations
			let aliases
			for (const m of batch) {
				if (!aliases && m.index[0] === 'userStatusMute') aliases = await aliasesFor(batch)
				cu.processSyncAction(m, ev, me, undefined, logger, aliases)
			}
			cases.push({
				fail,
				mutations: batch.map(m => ({
					index: m.index,
					operation: m.operation,
					action: Buffer.from(proto.SyncActionValue.encode(m.syncAction.value).finish()).toString('hex')
				})),
				calls,
				warnings,
				events
			})
		}
	// chatModificationToAppPatch
	const patches = []
	const original = Date.now
	for (const jid of posters)
		for (const statusMute of [true, false, 'yes', undefined]) {
			Date.now = () => 1700000000123
			try {
				const p = cu.chatModificationToAppPatch({ statusMute }, jid)
				patches.push({
					jid,
					statusMute: statusMute ?? null,
					patch: {
						type: p.type,
						index: p.index,
						apiVersion: p.apiVersion,
						operation: p.operation,
						action: Buffer.from(proto.SyncActionValue.encode(p.syncAction).finish()).toString('hex')
					}
				})
			} catch (e) {
				patches.push({ jid, statusMute: statusMute ?? null, error: { message: e.message, status: e.output?.statusCode ?? null } })
			} finally {
				Date.now = original
			}
		}
	process.stdout.write(JSON.stringify({ cases, patches }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
