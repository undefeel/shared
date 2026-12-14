import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const source = readFileSync(new URL('../Logic.js', import.meta.url), 'utf8')
  .replace(/^\.pragma library\s*/, '')
const logic = new Function(`${source}\nreturn { phase, incompatiblePeer, parseStatus, folderError, folderErrorText, scanErrorText, confirmArgv, cliResult, pauseDecision, watchRestartDelay, statusErrorAfterParse }`)()

const oldFixture = '{"running":true,"paused":false,"peers":[]}'
const blockedFixture = JSON.stringify({
  running: true,
  paused: false,
  syncing: true,
  folder_error: { code: 'root_empty', message: 'empty folder', token: 'tkn-42' }
})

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

const stringsSource = readFileSync(new URL('../Strings.js', import.meta.url), 'utf8').replace(/^\.pragma library\s*/, '')
const strings = new Function(stringsSource + '\nreturn { t, peerCaption, peerBadge, peerLink, host }')()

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
