// R35 (#3397, upstream v7.4.0): run upstream's own contacts, account_sync
// and MEX `LidChangeNotification` handlers (`handleContactsNotification`,
// `handleAccountSyncNotification` and `handleLidChangeNotification`, sliced
// from Socket/messages-recv.ts with their two address filters) on sequences
// of notifications, with a fake `learnLIDMappings` that fails when told to,
// and record every event and call. Also upstream's `parseLoginFailure` (at a
// fixed clock), `parseAccountDisclosures` and `fetchDefaultDisappearingMode`'s
// reading of a reply. Writes tests/fixtures/account_notifications_74.json.
// Run with upstream's tsx from a v7.4.0 worktree (node_modules linked):
//   tsx scripts/generate-account-notification-fixtures-74.mjs <upstream>/packages/baileys/src > tests/fixtures/account_notifications_74.json
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
const U = process.argv[2]
const recv = await readFile(U + '/Socket/messages-recv.ts', 'utf8')
const slice = (from, to) => {
	const i = recv.indexOf(from),
		j = recv.indexOf(to, i)
	if (i < 0 || j < 0) throw Error('upstream slice not found: ' + from)
	return recv.slice(i, j)
}
const filters = slice('const acceptNumberChange = makeAddressChangeFilter()', 'const handleMexNotification =')
const handlers = slice('/** says that a contact has a new LID', 'const handleUsernameNotification =')
const dispatch = slice("case 'account_sync':", "case 'link_code_companion_reg':")
const temp = await mkdtemp(join(tmpdir(), 'baileys-account-'))
try {
	await writeFile(
		join(temp, 'account.ts'),
		`import { getBinaryNodeChild, getBinaryNodeChildren, getAllBinaryNodeChildren, isLidUser, jidNormalizedUser } from ${JSON.stringify(U + '/WABinary/index.ts')}
import { makeAddressChangeFilter, parseAccountNotices, parseDisappearingMode, parseNumberChange, withDisappearingMode } from ${JSON.stringify(U + '/Utils/account-notifications.ts')}
import { describeError } from ${JSON.stringify(U + '/Utils/describe-error.ts')}
export function make(accountSettings, ignored, record) {
	const authState = { creds: { accountSettings } }
	const logger = { warn: () => {}, debug: () => {}, info: () => {}, error: () => {}, trace: () => {} }
	const ev = {
		emit: (name, value) => {
			record.push({ event: name, data: JSON.parse(JSON.stringify(value)) })
			// the socket's creds.update merges a synced setting with the others
			if (name === 'creds.update' && value.accountSettings) {
				authState.creds.accountSettings = { ...authState.creds.accountSettings, ...value.accountSettings }
			}
		}
	}
	const shouldIgnoreJid = jid => ignored.includes(jid)
	let failures = 0
	const learnLIDMappings = async pairs => {
		record.push({ learn: JSON.parse(JSON.stringify(pairs)) })
		if (failures > 0) {
			failures--
			throw Error('store down')
		}
	}
	const learnUsernames = (updates, timestamp) => record.push({ usernames: updates, timestamp })
	const fetchDefaultDisappearingMode = async () => record.push({ fetch: 'disappearing_mode' })
	const runDetached = fn => void fn()
	${filters}
	${handlers}
	const processNotification = async node => {
		const [child] = getAllBinaryNodeChildren(node)
		switch (node.attrs.type) {
			${dispatch}
		}
	}
	return {
		failNext: n => (failures = n),
		notification: processNotification,
		lidChange: (data, t) => handleLidChangeNotification(data, t),
		settings: () => authState.creds.accountSettings
	}
}`
	)
	const { make } = await import(join(temp, 'account.ts'))
	const { parseLoginFailure } = await import(U + '/Utils/login-failure.ts')
	const { parseAccountDisclosures, parseDisappearingMode, withDisappearingMode } = await import(
		U + '/Utils/account-notifications.ts'
	)
	const { getBinaryNodeChild } = await import(U + '/WABinary/index.ts')
	const keep = value => JSON.parse(JSON.stringify(value, (k, v) => (v === undefined ? { $undefined: true } : v)))
	const clean = attrs => Object.fromEntries(Object.entries(attrs).filter(([, v]) => v !== undefined))
	const node = (tag, attrs = {}, content) => ({ tag, attrs: clean(attrs), ...(content !== undefined && { content }) })
	const numbers = [undefined, '', '0', '5', '12', '-1', '1.5', 'abc', ' 7 ', '0x10', '1e3', '9007199254740993', '86400']
	const notification = (type, children, t = '1700000000') =>
		node('notification', { from: 's.whatsapp.net', type, id: 'N', t }, children)

	const scenarios = []
	const add = (name, steps, { settings = {}, ignored = [] } = {}) => scenarios.push({ name, settings, ignored, steps })

	// account_sync: the timer, with every kind of value, then the same and an older one
	for (const duration of numbers) {
		for (const t of ['100', undefined, 'x', '0']) {
			for (const action of [undefined, 'modify', 'set']) {
				add(`timer ${duration}/${t}/${action}`, [
					{ node: notification('account_sync', [node('disappearing_mode', { duration, t, action })]) }
				])
			}
		}
	}
	const timer = (duration, t, action) =>
		({ node: notification('account_sync', [node('disappearing_mode', { duration, t, action })]) })
	add('timer same, older, newer', [timer('86400', '100'), timer('86400', '100'), timer('604800', '99'), timer('604800', '101'), timer('0', '101')])
	add('timer against stored', [timer('86400', '100'), timer('0', '100')], {
		settings: { unarchiveChats: true, defaultDisappearingMode: { ephemeralExpiration: 86400, ephemeralSettingTimestamp: 100 } }
	})
	add('timer against stored without time', [timer('86400', '50')], {
		settings: { defaultDisappearingMode: { ephemeralExpiration: 86400 } }
	})
	add('timer against stored newer', [timer('7', '99'), timer('7', '200')], {
		settings: { defaultDisappearingMode: { ephemeralExpiration: 1, ephemeralSettingTimestamp: 150 } }
	})
	add('account_sync without child', [{ node: notification('account_sync', undefined) }])
	add('account_sync unknown child', [{ node: notification('account_sync', [node('privacy', { a: '1' })]) }])
	add('blocklist', [
		{
			node: notification('account_sync', [
				node('blocklist', {}, [
					node('item', { jid: '201@lid', action: 'block' }),
					node('item', { jid: '15550000001@s.whatsapp.net', action: 'unblock' }),
					node('item', { action: 'block' })
				])
			])
		}
	])
	// notices
	for (const id of [undefined, '', 'n1']) {
		for (const stage of [undefined, '5', '105', 'x', '-5', '0']) {
			for (const version of [undefined, '', '2']) {
				add(`notice ${id}/${stage}/${version}`, [
					{ node: notification('account_sync', [node('notice', { id, stage, version, t: numbers[(scenarios.length % 13)] })]) }
				])
			}
		}
	}
	add('tos', [
		{
			node: notification('account_sync', [
				node('tos', {}, [
					node('notice', { id: 'a', state: 'true' }),
					node('notice', { id: 'b', state: 'false' }),
					node('notice', { id: 'c' }),
					node('notice', { id: '', state: 'false' }),
					node('other', { id: 'd' })
				])
			])
		}
	])
	add('tos empty', [{ node: notification('account_sync', [node('tos', {}, [])]) }])

	// contacts: number changes
	const modify = (attrs, t) => ({ node: notification('contacts', [node('modify', attrs)], t) })
	const P1 = '15550000001@s.whatsapp.net',
		P2 = '15550000002@s.whatsapp.net',
		P3 = '15550000003@s.whatsapp.net',
		L1 = '201@lid',
		L2 = '202@lid'
	const pnForms = [P1, '15550000001:3@s.whatsapp.net', '15550000001@c.us', '201@lid', '15550000001@hosted', '', undefined, 'garbage']
	for (const old of pnForms) {
		for (const lids of [{}, { old_lid: L1, new_lid: L2 }, { old_lid: L1, new_lid: L1 }, { old_lid: L1 }, { old_lid: 'x', new_lid: L2 }, { old_lid: P1, new_lid: '202:4@lid' }]) {
			add(`number change ${old} ${JSON.stringify(lids)}`, [modify({ old, new: P2, ...lids })])
		}
	}
	add('number change twice, then older', [
		modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100'),
		modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100'),
		modify({ old: P2, new: P3 }, '99'),
		modify({ old: P2, new: P3 }, '101'),
		modify({ old: P1, new: P2 }, '100')
	])
	add('number change without time, twice', [modify({ old: P1, new: P2 }, undefined), modify({ old: P1, new: P2 }, undefined), modify({ old: P2, new: P1 }, 'x')])
	add('number change learn fails once', [{ fail: 1 }, modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100'), modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100')])
	add('number change learn fails twice, then stored', [
		{ fail: 2 },
		modify({ old: P1, new: P2, old_lid: L1, new_lid: L1 }, '100'),
		modify({ old: P1, new: P2, old_lid: L1, new_lid: L1 }, '100'),
		modify({ old: P1, new: P2, old_lid: L1, new_lid: L1 }, '100')
	])
	add('number change ignored', [modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100'), modify({ old: P3, new: P2 }, '100')], { ignored: [L2] })
	add('number change ignored by number', [modify({ old: P1, new: P2 }, '100')], { ignored: [P1] })
	add('number change other addresses', [modify({ old: P1, new: P2, old_lid: L1, new_lid: L2 }, '100'), modify({ old: P3, new: '15550000004@s.whatsapp.net', old_lid: L2 }, '50')])
	// contacts: update, sync, nothing
	for (const jid of [P1, '15550000001:2@s.whatsapp.net', L1, '', undefined, '123-456@g.us']) {
		add(`contacts update ${jid}`, [{ node: notification('contacts', [node('update', { jid, hash: 'h' })]) }])
	}
	add('contacts update ignored', [{ node: notification('contacts', [node('update', { jid: P1 })]) }], { ignored: [P1] })
	for (const after of numbers) {
		add(`contacts sync ${after}`, [{ node: notification('contacts', [node('sync', { after })]) }])
	}
	add('contacts modify and update', [{ node: notification('contacts', [node('update', { jid: P3 }), node('modify', { old: P1, new: P2 })]) }])
	add('contacts empty', [{ node: notification('contacts', []) }, { node: notification('contacts', [node('remove', { jid: P1 })]) }])

	// MEX LID changes
	const lidChange = (payload, t = '1700000000') => ({ mex: { xwa2_notify_lid_change: payload }, t })
	for (const old of [L1, '201:5@lid', P1, '', undefined, null, 'x']) {
		for (const nu of [L2, L1, undefined, '202@hosted.lid']) {
			add(`lid change ${old} ${nu}`, [lidChange({ old, new: nu })])
		}
	}
	add('lid change repeated and older', [
		lidChange({ old: L1, new: L2 }, '100'),
		lidChange({ old: L1, new: L2 }, '100'),
		lidChange({ old: L2, new: '203@lid' }, '99'),
		lidChange({ old: L2, new: '203@lid' }, 'x'),
		lidChange({ old: '203@lid', new: '204@lid' }, undefined),
		lidChange({ old: L2, new: '203@lid' }, '1.5')
	])
	add('lid change ignored', [lidChange({ old: L1, new: L2 })], { ignored: [L1] })
	add('lid change without payload', [{ mex: {}, t: '1' }])

	for (const scenario of scenarios) {
		const record = []
		const socket = make(structuredClone(scenario.settings), scenario.ignored, record)
		scenario.results = []
		for (const step of scenario.steps) {
			record.length = 0
			if (step.fail !== undefined) socket.failNext(step.fail)
			else if (step.node) await socket.notification(step.node)
			else await socket.lidChange(step.mex, step.t)
			await new Promise(resolve => setTimeout(resolve, 0))
			scenario.results.push(keep(record))
		}
		scenario.final = keep(socket.settings())
	}

	// login failures at a fixed clock
	const NOW = 1700000000123
	const realNow = Date.now
	Date.now = () => NOW
	const failures = []
	const reasons = [undefined, '', '0', '400', '401', '402', '403', '405', '406', '409', '500', '501', '503', '404', 'abc', '401.5', '999']
	for (const reason of reasons) {
		for (const expire of [undefined, '', '0', '3600', '-1', '1e10', '9999999999', 'x', '1.5']) {
			const attrs = clean({ reason, expire })
			failures.push({ attrs, result: keep(parseLoginFailure({ tag: 'failure', attrs })) })
		}
	}
	for (const extra of [
		{ code: '12', message: 'm', url: 'https://x', logout_message_header: 'H', logout_message_subtext: 'T' },
		{ code: '', message: '', url: '', logout_message_header: '', logout_message_subtext: '' }
	]) {
		const attrs = { reason: '402', expire: '60', ...extra }
		failures.push({ attrs, result: keep(parseLoginFailure({ tag: 'failure', attrs })) })
	}
	Date.now = realNow

	// disclosures
	const disclosures = []
	const reply = children => node('iq', { type: 'result' }, children)
	for (const id of [undefined, '', 'd1']) {
		for (const type of [undefined, '', 'tos']) {
			for (const stage of [undefined, '5', 'x', '-1']) {
				const r = reply([node('notice', { id, type, stage, version: stage && '3', t: stage && '1700000000' })])
				disclosures.push({ reply: r, result: keep(parseAccountDisclosures(r)) })
			}
		}
	}
	const many = reply([node('notice', { id: 'a' }), node('other', { id: 'b' }), node('notice', { id: 'c', t: '0' })])
	disclosures.push({ reply: many, result: keep(parseAccountDisclosures(many)) })
	disclosures.push({ reply: reply(undefined), result: keep(parseAccountDisclosures(reply(undefined))) })

	// the timer query's reply, against stored settings
	const fetches = []
	for (const duration of numbers) {
		for (const t of ['100', '', undefined]) {
			for (const stored of [{}, { defaultDisappearingMode: { ephemeralExpiration: 86400, ephemeralSettingTimestamp: 100 } }]) {
				const r = reply([node('disappearing_mode', { duration, t })])
				const mode = parseDisappearingMode(getBinaryNodeChild(r, 'disappearing_mode'))
				fetches.push({
					reply: r,
					settings: stored,
					mode: keep(mode ?? null),
					update: keep((mode && withDisappearingMode(stored, mode)) ?? null)
				})
			}
		}
	}
	fetches.push({ reply: reply(undefined), settings: {}, mode: null, update: null })

	process.stdout.write(JSON.stringify({ now: NOW, scenarios, failures, disclosures, fetches }, null, 1) + '\n')
} finally {
	await rm(temp, { recursive: true, force: true })
}
