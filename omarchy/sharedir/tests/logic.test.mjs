import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const source = readFileSync(new URL('../Logic.js', import.meta.url), 'utf8')
  .replace(/^\.pragma library\s*/, '')
const logic = new Function(`${source}\nreturn { phase, incompatiblePeer, parseStatus, folderError, folderErrorText, scanErrorText, confirmArgv, cliResult, pauseDecision, watchRestartDelay, statusErrorAfterParse, historySummary, historyReadingsUnavailable, parseHistoryPage, historyListIdentity, historyListArgv, historyEntryIdentity, historyRestoreArgv, historyDeleteArgv, historyRestoreName, historyDeleteSucceeded, massChange, massChangeIdentity, massChangeCandidateIdentity, massChangeResponseMatches, massChangeArgv, massChangeReady, redactToken }`)()

const oldFixture = '{"running":true,"paused":false,"peers":[]}'
const blockedFixture = JSON.stringify({
  running: true,
  paused: false,
  syncing: true,
  folder_error: { code: 'root_empty', message: 'empty folder', token: 'tkn-42' }
})
const historyFixture = {
  id: '0123456789abcdef0123456789abcdef',
  name: 'docs/long file.txt',
  event: 'replaced',
  created_at: '2026-12-14T12:00:00Z',
  size: 0,
  protected: true,
  has_snapshot: true,
  changed: true
}

test('optional history and mass-change status remains safe for older daemons', () => {
  const status = logic.parseStatus(oldFixture)
  assert.equal(logic.historySummary(status), null)
  assert.equal(logic.massChange(status), null)
  assert.equal(logic.historyListArgv('sharedir', status, '', ''), null)
  assert.equal(logic.massChangeReady(status), false)
})

test('history uses generation zero, exact argv, bounded JSON and per-entry identity', () => {
  const status = { running: true, history: {
    generation: 0, versions: 1, logical_bytes: 0, limit_bytes: 1000,
    free_bytes: 2000, reserve_bytes: 500, blocked: false, reason_code: ''
  } }
  assert.equal(logic.historySummary(status).generation, 0)
  assert.deepEqual(logic.historyListArgv('/path with spaces/sharedir', status, '', 'docs/long file.txt'), [
    '/path with spaces/sharedir', 'history', 'list', '--generation', '0', '--limit', '50',
    '--name', 'docs/long file.txt', '--json'
  ])
  const pageJson = JSON.stringify({generation: 0, entries: [historyFixture], next_cursor: 'cursor_2'})
  const page = logic.parseHistoryPage(pageJson, 0)
  assert.deepEqual(page, {generation: 0, entries: [historyFixture], next_cursor: 'cursor_2'})
  assert.equal(logic.parseHistoryPage(pageJson, 1), null)
  assert.equal(logic.parseHistoryPage(JSON.stringify({
    generation: 1, entries: [historyFixture], next_cursor: 'cursor_2'
  }), status.history.generation), null)
  assert.equal(logic.parseHistoryPage(JSON.stringify({
    entries: [historyFixture], next_cursor: 'cursor_2'
  }), 0), null)
  assert.equal(logic.parseHistoryPage(JSON.stringify({
    generation: -1, entries: [historyFixture], next_cursor: ''
  }), 0), null)
  const identity = logic.historyEntryIdentity(historyFixture, 0)
  assert.deepEqual(logic.historyRestoreArgv('sharedir', status, historyFixture, 'snapshot', identity), [
    'sharedir', 'history', 'restore', '--generation', '0', '--id', historyFixture.id,
    '--variant', 'snapshot', '--json'
  ])
  assert.deepEqual(logic.historyDeleteArgv('sharedir', status, historyFixture, identity), [
    'sharedir', 'history', 'delete', '--generation', '0', '--id', historyFixture.id,
    '--confirm', '--json'
  ])
  status.history.generation = 1
  assert.equal(logic.historyRestoreArgv('sharedir', status, historyFixture, 'original', identity), null)
  assert.equal(logic.historyRestoreName('{"name":"docs/file-restored.txt"}', 0), 'docs/file-restored.txt')
  assert.equal(logic.historyRestoreName('{"name":"docs/file-restored.txt"}', 1), '')
  assert.equal(logic.historyDeleteSucceeded('{"deleted":true}', 0), true)
  assert.equal(logic.historyDeleteSucceeded('{"deleted":true}', 1), false)
  assert.equal(logic.parseHistoryPage(JSON.stringify({
    generation: 0, entries: [Object.assign({}, historyFixture, { id: 'bad' })], next_cursor: ''
  }), 0), null)
})

test('unavailable history readings do not become zero; healthy zero and verified blocks retain values', () => {
  const summary = (reason_code, blocked, versions, logical_bytes) => logic.historySummary({ history: {
    generation: 0, versions, logical_bytes, limit_bytes: 8192,
    free_bytes: 16384, reserve_bytes: 2048, blocked, reason_code
  } })
  const unknown = summary('history_unavailable', true, 0, 0)
  assert.equal(unknown.generation, 0)
  assert.equal(logic.historyReadingsUnavailable(unknown), true)
  const collision = summary('history_collision', true, 7, 6144)
  assert.equal(logic.historyReadingsUnavailable(collision), true)

  const healthyZero = summary('', false, 0, 0)
  assert.equal(logic.historyReadingsUnavailable(healthyZero), false)
  assert.equal(healthyZero.versions, 0)
  assert.equal(healthyZero.logical_bytes, 0)

  for (const reason of ['history_capacity', 'history_path_limit', 'history_free_floor']) {
    const verifiedBlock = summary(reason, true, 3, 4096)
    assert.equal(logic.historyReadingsUnavailable(verifiedBlock), false, reason)
    assert.equal(verifiedBlock.versions, 3)
    assert.equal(verifiedBlock.logical_bytes, 4096)
  }
})

test('mass decision argv binds the currently displayed status and omits unavailable actions', () => {
  const status = { running: true, mass_change: {
    direction: 'inbound', peer_id: 'peer-full-id', peer_name: 'Laptop',
    state: 'awaiting_decision', delete_count: 0, replace_count: 2, baseline_files: 0,
    delete_examples: null, replace_examples: ['docs/a.txt'], token: 'raw; $HOME',
    reason_code: 'threshold_exceeded', reason: 'two replacements'
  } }
  const identity = logic.massChangeIdentity(status)
  const candidateIdentity = logic.massChangeCandidateIdentity(status)
  assert.deepEqual(logic.massChangeArgv('/sharedir', status, 'approve', identity), [
    '/sharedir', 'mass-change', 'approve', '--direction', 'inbound',
    '--peer', 'peer-full-id', '--token', 'raw; $HOME'
  ])
  status.mass_change.replace_count = 3
  assert.equal(logic.massChangeArgv('/sharedir', status, 'approve', identity), null)
  status.mass_change.state = 'approval_requested'
  assert.equal(logic.massChangeResponseMatches(status, identity, candidateIdentity, 'approve'), false)
  status.mass_change.replace_count = 2
  assert.equal(logic.massChangeArgv('/sharedir', status, 'decline', logic.massChangeIdentity(status)), null)
  assert.equal(logic.massChangeResponseMatches(status, identity, candidateIdentity, 'approve'), true)
  status.mass_change.state = 'declined'
  assert.equal(logic.massChangeResponseMatches(status, identity, candidateIdentity, 'approve'), false)
  assert.equal(logic.massChangeResponseMatches(status, identity, candidateIdentity, 'decline'), false)
  status.mass_change = {
    direction: 'outbound', state: 'awaiting_decision', delete_count: 0,
    replace_count: 0, baseline_files: 0, token: 'outbound-token'
  }
  assert.deepEqual(logic.massChangeArgv('/sharedir', status, 'decline', logic.massChangeIdentity(status)), [
    '/sharedir', 'mass-change', 'decline', '--direction', 'outbound', '--token', 'outbound-token'
  ])
  assert.equal(logic.redactToken('failed raw; $HOME', 'raw; $HOME'), 'failed [redacted]')
})

const stringsSource = readFileSync(new URL('../Strings.js', import.meta.url), 'utf8').replace(/^\.pragma library\s*/, '')
const strings = new Function(stringsSource + '\nreturn { t, peerCaption, peerBadge, peerLink, host }')()

test('legacy status fixture has no folder error', () => {
  const status = logic.parseStatus(oldFixture)
  assert.equal(status.running, true)
  assert.equal(logic.folderError(status), null)
})

test('blocked status fixture stays visible while running and explains root_empty', () => {
  const status = logic.parseStatus(blockedFixture)
  assert.equal(status.running, true)
  assert.deepEqual(logic.folderError(status), status.folder_error)
  assert.equal(logic.folderErrorText(status, 'en'), 'The folder is empty')
  assert.equal(logic.folderErrorText(status, 'ru'), 'Папка пуста')
})

test('reset confirmation requires explicit action and builds argv entries', () => {
  const status = logic.parseStatus(blockedFixture)
  assert.deepEqual(logic.confirmArgv('/path with spaces/sharedir', status, 'reset'), [
    '/path with spaces/sharedir', 'folder-confirm', '--action', 'reset', '--token', 'tkn-42'
  ])
  assert.equal(logic.confirmArgv('sharedir', status, 'other'), null)
})

test('rebind confirmation passes the exact token as one argv entry', () => {
  const status = logic.parseStatus(blockedFixture)
  status.folder_error.token = 'token; $HOME'
  assert.deepEqual(logic.confirmArgv('sharedir', status, 'rebind'), [
    'sharedir', 'folder-confirm', '--action', 'rebind', '--token', 'token; $HOME'
  ])
})

test('stale token / HTTP 409 keeps the folder blocked and asks for a fresh status', () => {
  const status = logic.parseStatus(blockedFixture)
  const result = logic.cliResult(status, 'rebind', 1, 'stale folder confirmation token')
  assert.equal(result.status, status)
  assert.equal(logic.folderError(result.status).token, 'tkn-42')
  assert.equal(result.lastError, 'stale folder confirmation token')
  assert.equal(result.lastResult, 'folder-confirm-stale')
})

test('HTTP 409 response is recognized as a stale confirmation', () => {
  const status = logic.parseStatus(blockedFixture)
  assert.equal(logic.cliResult(status, 'reset', 1, 'Conflict (409)').lastResult, 'folder-confirm-stale')
})

test('failed confirmation remains an error even without CLI stderr', () => {
  const status = logic.parseStatus(blockedFixture)
  const result = logic.cliResult(status, 'reset', 1, '')
  assert.ok(logic.folderError(result.status))
  assert.equal(result.lastError, 'Command failed')
  assert.equal(result.lastResult, 'folder-confirm-failed')
})

test('successful reset reports its result while the old status awaits refresh', () => {
  const status = logic.parseStatus(blockedFixture)
  const result = logic.cliResult(status, 'reset', 0, '')
  assert.equal(result.lastResult, 'folder-reset-success')
  assert.equal(result.lastError, '')
  assert.ok(logic.folderError(result.status))
})

test('successful rebind reports its result while the old status awaits refresh', () => {
  const status = logic.parseStatus(blockedFixture)
  const result = logic.cliResult(status, 'rebind', 0, '')
  assert.equal(result.lastResult, 'folder-rebind-success')
  assert.equal(result.lastError, '')
  assert.ok(logic.folderError(result.status))
})

test('scan_error has a readable localized message without becoming a folder block', () => {
  const status = logic.parseStatus(JSON.stringify({
    running: true,
    scan_error: { message: 'permission denied', path: 'docs/a.txt' }
  }))
  assert.equal(logic.folderError(status), null)
  assert.equal(logic.scanErrorText(status, 'en'), 'Scan error: permission denied · docs/a.txt')
  assert.equal(logic.scanErrorText(status, 'ru'), 'Ошибка сканирования: permission denied · docs/a.txt')
})

test('resume CLI success does not clear the root block from current status', () => {
  const status = logic.parseStatus(blockedFixture)
  const result = logic.cliResult(status, 'resume', 0, '')
  assert.equal(result.status, status)
  assert.ok(logic.folderError(result.status))
})

test('new history and mass-change UI strings have Russian translations', () => {
  const keys = [
    'Mass-change review', 'Approve only this exact set on this device',
    'Decision completed: approved this set on this device',
    'Decline and keep it blocked until the files change and are rescanned',
    'History', 'History readings are unavailable', 'History usage: %1 / %2', 'Restore pre-change snapshot',
    'Delete %1 permanently? Both retained variants will be removed. A write through an already-open descriptor can still create or alter a late file.',
    'Loading history…', 'History action pending…'
  ]
  for (const key of keys) assert.notEqual(strings.t('ru', key), key, key)
})


test('pause is refused while a control command is already running', () => {
  const status = logic.parseStatus(oldFixture)
  const decision = logic.pauseDecision(status, true, true)
  assert.equal(decision.ok, false)
  assert.equal(decision.reason, 'busy')
  const free = logic.pauseDecision(status, false, true)
  assert.equal(free.ok, true)
  assert.equal(free.reason, '')
})

test('resume cannot lift a blocked folder and reports the blocked reason', () => {
  const status = logic.parseStatus(blockedFixture)
  const decision = logic.pauseDecision(status, false, false)
  assert.equal(decision.ok, false)
  assert.equal(decision.reason, 'blocked')
  // pause поверх блока допустим: снять паузу — нельзя.
  assert.equal(logic.pauseDecision(status, false, true).ok, true)
})

test('watch restart delay backs off exponentially and caps at 60 seconds', () => {
  assert.equal(logic.watchRestartDelay(0), 3000)
  assert.equal(logic.watchRestartDelay(1), 6000)
  assert.equal(logic.watchRestartDelay(3), 24000)
  assert.equal(logic.watchRestartDelay(4), 48000)
  assert.equal(logic.watchRestartDelay(5), 60000)
  assert.equal(logic.watchRestartDelay(9), 60000)
})

test('only the invalid-status error clears on a good parse; others survive', () => {
  assert.equal(logic.statusErrorAfterParse('sharedir: invalid status'), '')
  assert.equal(logic.statusErrorAfterParse('sharedir: pair: no such paired device'), 'sharedir: pair: no such paired device')
  assert.equal(logic.statusErrorAfterParse(''), '')
})

test('peer and candidate hosts drop the port and IPv6 brackets alike', () => {
  assert.equal(strings.host('192.168.0.17:22100'), '192.168.0.17')
  assert.equal(strings.host('[fe80::1]:22100'), 'fe80::1')
  assert.equal(strings.host('relay'), 'relay')
  const peer = { connected: true, addr: '[fe80::1]:22100' }
  assert.equal(strings.peerLink('en', peer), 'direct · fe80::1')
})

test('v1 incompatible status cannot appear synced; root and pause win', () => {
  const status = logic.parseStatus(JSON.stringify({
    running: true, syncing: true, paused: false,
    peers: [{id: 'v1', connected: true, syncing: false, state: 'incompatible',
      error_code: 'protocol_incompatible', error_message: 'expected 2',
      expected_protocol: 2, received_protocol: '1'}]
  }))
  assert.equal(logic.phase(status, true), 'incompatible')
  assert.equal(logic.phase(status, false), 'paused')
  status.folder_error = {code: 'root_changed', token: 't'}
  assert.equal(logic.phase(status, false), 'blocked')
  for (const language of ['en', 'ru']) {
    const message = strings.peerCaption(language, status.peers[0])
    assert.equal(message, strings.t(language, 'Update the other machine to the same sharedir version'))
    assert.ok(!message.includes('Up to date'))
  }
})

test('missing status is down and error-code-only peers have an incompatible badge', () => {
  assert.equal(logic.phase(null, true), 'down')
  assert.equal(logic.phase(undefined, true), 'down')
  const peer = {state: 'synced', error_code: 'protocol_incompatible'}
  assert.equal(logic.phase({running: true, peers: [peer]}, true), 'incompatible')
  for (const language of ['en', 'ru'])
    assert.equal(strings.peerBadge(language, peer), strings.t(language, 'Incompatible version'))
})

test('invalid peer index is explained per device without raw peer text', () => {
  const peer = {state: 'retry', error_code: 'invalid_peer_index',
    error_message: 'raw peer detail 0123456789abcdef', failed: 0}
  for (const language of ['en', 'ru']) {
    assert.equal(strings.peerBadge(language, peer), strings.t(language, 'Invalid index'))
    const caption = strings.peerCaption(language, peer)
    assert.equal(caption, strings.t(language,
      'The other device sent an invalid file index; retrying automatically'))
    assert.ok(!caption.includes('raw peer detail') && !caption.includes('0123456789abcdef'))
  }
  assert.notEqual(strings.peerBadge('ru', peer), 'Invalid index')

  const ordinaryRetry = {state: 'retry', failed: 0}
  assert.notEqual(strings.peerCaption('en', ordinaryRetry), strings.peerCaption('en', peer))
  assert.equal(strings.peerCaption('en', ordinaryRetry), strings.t('en', '%1 files failed, retrying', [0]))
  assert.equal(strings.peerBadge('en', ordinaryRetry), strings.t('en', 'retrying'))
  const failed = {state: 'retry', error_code: 'invalid_peer_index', failed: 3}
  assert.equal(strings.peerCaption('en', failed), strings.t('en', '%1 files failed, retrying', [3]))

  const incompatible = {state: 'incompatible', error_code: 'protocol_incompatible'}
  assert.equal(strings.peerBadge('en', incompatible), strings.t('en', 'Incompatible version'))
  assert.equal(strings.peerCaption('en', incompatible),
    strings.t('en', 'Update the other machine to the same sharedir version'))
  const recovered = {state: 'synced', last_sync: '2026-12-15T12:00:00Z'}
  assert.equal(strings.peerBadge('en', recovered), strings.t('en', 'online'))
  assert.ok(!/invalid/i.test(strings.peerBadge('en', recovered)))
  assert.ok(!/invalid/i.test(strings.peerCaption('en', recovered)))
})
