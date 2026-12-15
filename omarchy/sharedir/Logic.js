.pragma library

// Чистая логика status/control, без зависимости от Qt и Quickshell.
function parseStatus(value) {
  try {
    var status = typeof value === "string" ? JSON.parse(value) : value
    return status && typeof status === "object" && !Array.isArray(status) ? status : null
  } catch (e) {
    return null
  }
}
function nonnegativeInteger(value) {
  return typeof value === "number" && isFinite(value) &&
    Math.floor(value) === value && value >= 0 && value <= 9007199254740991
}

function historySummary(status) {
  var history = status && status.history
  if (!history || typeof history !== "object" || Array.isArray(history)) return null
  if (!nonnegativeInteger(history.generation) ||
      !nonnegativeInteger(history.versions) ||
      !nonnegativeInteger(history.logical_bytes) ||
      !nonnegativeInteger(history.limit_bytes) ||
      !nonnegativeInteger(history.free_bytes) ||
      !nonnegativeInteger(history.reserve_bytes) ||
      typeof history.blocked !== "boolean" ||
      (history.reason_code !== undefined && typeof history.reason_code !== "string")) return null
  return history
}
function historyReadingsUnavailable(history) {
  return !!history && history.blocked === true &&
    (history.reason_code === "history_unavailable" || history.reason_code === "history_collision")
}


function canonicalHistoryName(name) {
  if (typeof name !== "string" || name === "" || name.charAt(0) === "/" ||
      name.indexOf("\\") !== -1 || name.indexOf("\u0000") !== -1) return false
  var parts = name.split("/")
  for (var i = 0; i < parts.length; i++)
    if (parts[i] === "" || parts[i] === "." || parts[i] === "..") return false
  return true
}

function historyEntry(value) {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      typeof value.id !== "string" || !/^[0-9a-f]{32}$/.test(value.id) ||
      !canonicalHistoryName(value.name) ||
      (value.event !== "deleted" && value.event !== "replaced") ||
      typeof value.created_at !== "string" || !isFinite(Date.parse(value.created_at)) ||
      !nonnegativeInteger(value.size) ||
      typeof value.protected !== "boolean" ||
      typeof value.has_snapshot !== "boolean" ||
      typeof value.changed !== "boolean") return null
  return {
    id: value.id,
    name: value.name,
    event: value.event,
    created_at: value.created_at,
    size: value.size,
    protected: value.protected,
    has_snapshot: value.has_snapshot,
    changed: value.changed
  }
}

function parseHistoryPage(value, expectedGeneration) {
  try {
    var page = typeof value === "string" ? JSON.parse(value) : value
    if (!nonnegativeInteger(expectedGeneration) || !page ||
        typeof page !== "object" || Array.isArray(page) ||
        !nonnegativeInteger(page.generation) || page.generation !== expectedGeneration ||
        !Array.isArray(page.entries) || page.entries.length > 50 ||
        typeof page.next_cursor !== "string" ||
        (page.next_cursor !== "" && !/^[A-Za-z0-9_-]+$/.test(page.next_cursor))) return null
    var entries = []
    for (var i = 0; i < page.entries.length; i++) {
      var entry = historyEntry(page.entries[i])
      if (!entry) return null
      entries.push(entry)
    }
    return { generation: page.generation, entries: entries, next_cursor: page.next_cursor }
  } catch (e) {
    return null
  }
}

function historyListIdentity(generation, cursor, name) {
  if (!nonnegativeInteger(generation)) return ""
  return JSON.stringify([generation, String(cursor || ""), String(name || "")])
}

function historyEntryIdentity(entry, generation) {
  var valid = historyEntry(entry)
  if (!valid || !nonnegativeInteger(generation)) return ""
  return JSON.stringify([generation, valid.id, valid.name, valid.event, valid.created_at,
    valid.size, valid.protected, valid.has_snapshot, valid.changed])
}

function historyListArgv(binary, status, cursor, name) {
  var history = historySummary(status)
  var pageCursor = String(cursor || "")
  var filterName = String(name || "")
  if (!status || status.running !== true || !history ||
      (pageCursor !== "" && !/^[A-Za-z0-9_-]+$/.test(pageCursor))) return null
  var args = [String(binary), "history", "list", "--generation", String(history.generation),
    "--limit", "50"]
  if (pageCursor !== "") args.push("--cursor", pageCursor)
  if (filterName !== "") args.push("--name", filterName)
  args.push("--json")
  return args
}

function historyRestoreArgv(binary, status, entry, variant, expectedIdentity) {
  var history = historySummary(status)
  var valid = historyEntry(entry)
  if (!status || status.running !== true || !history || !valid ||
      historyEntryIdentity(valid, history.generation) !== expectedIdentity ||
      (variant !== "original" && variant !== "snapshot") ||
      (variant === "snapshot" && (!valid.changed || !valid.has_snapshot))) return null
  return [String(binary), "history", "restore", "--generation", String(history.generation),
    "--id", valid.id, "--variant", variant, "--json"]
}

function historyDeleteArgv(binary, status, entry, expectedIdentity) {
  var history = historySummary(status)
  var valid = historyEntry(entry)
  if (!status || status.running !== true || !history || !valid ||
      historyEntryIdentity(valid, history.generation) !== expectedIdentity) return null
  return [String(binary), "history", "delete", "--generation", String(history.generation),
    "--id", valid.id, "--confirm", "--json"]
}

function historyRestoreName(stdout, exitCode) {
  if (exitCode !== 0) return ""
  try {
    var result = JSON.parse(String(stdout || ""))
    return result && typeof result.name === "string" && canonicalHistoryName(result.name)
      ? result.name : ""
  } catch (e) {
    return ""
  }
}

function historyDeleteSucceeded(stdout, exitCode) {
  if (exitCode !== 0) return false
  try {
    var result = JSON.parse(String(stdout || ""))
    return !!result && result.deleted === true
  } catch (e) {
    return false
  }
}

function massChange(status) {
  var value = status && status.mass_change
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      (value.direction !== "inbound" && value.direction !== "outbound") ||
      typeof value.state !== "string") return null
  function examples(items) {
    if (!Array.isArray(items)) return []
    var result = []
    for (var i = 0; i < items.length && result.length < 10; i++)
      if (canonicalHistoryName(items[i])) result.push(items[i])
    return result
  }
  return {
    direction: value.direction,
    peer_id: typeof value.peer_id === "string" ? value.peer_id : "",
    peer_name: typeof value.peer_name === "string" ? value.peer_name : "",
    state: value.state,
    delete_count: nonnegativeInteger(value.delete_count) ? value.delete_count : null,
    replace_count: nonnegativeInteger(value.replace_count) ? value.replace_count : null,
    baseline_files: nonnegativeInteger(value.baseline_files) ? value.baseline_files : null,
    delete_examples: examples(value.delete_examples),
    replace_examples: examples(value.replace_examples),
    token: value.state === "awaiting_decision" && typeof value.token === "string" ? value.token : "",
    reason_code: typeof value.reason_code === "string" ? value.reason_code : "",
    reason: typeof value.reason === "string" ? value.reason : ""
  }
}

function massChangeReady(status) {
  var value = massChange(status)
  return !!(status && status.running === true && value &&
    value.state === "awaiting_decision" && value.token !== "" &&
    value.delete_count !== null && value.replace_count !== null &&
    value.baseline_files !== null &&
    (value.direction !== "inbound" || value.peer_id !== ""))
}

function massChangeIdentity(status) {
  var value = massChange(status)
  if (!value) return ""
  return JSON.stringify([value.direction, value.peer_id, value.peer_name, value.state,
    value.delete_count, value.replace_count, value.baseline_files, value.delete_examples,
    value.replace_examples, value.token])
}

function massChangeCandidateIdentity(status) {
  var value = massChange(status)
  if (!value) return ""
  return JSON.stringify([value.direction, value.peer_id, value.peer_name, value.delete_count,
    value.replace_count, value.baseline_files, value.delete_examples, value.replace_examples])
}

function massChangeResponseMatches(status, expectedIdentity, expectedCandidateIdentity, decision) {
  if (!expectedIdentity || !expectedCandidateIdentity ||
      (decision !== "approve" && decision !== "decline")) return false
  if (massChangeIdentity(status) === expectedIdentity) return true
  var value = massChange(status)
  if (!value || massChangeCandidateIdentity(status) !== expectedCandidateIdentity) return false
  if (decision === "approve")
    return value.state === "approval_requested" || value.state === "applying" ||
      value.state === "approved_waiting_root_confirmation"
  return false
}

function massChangeArgv(binary, status, decision, expectedIdentity) {
  if ((decision !== "approve" && decision !== "decline") ||
      !massChangeReady(status) || massChangeIdentity(status) !== expectedIdentity) return null
  var value = massChange(status)
  var args = [String(binary), "mass-change", decision, "--direction", value.direction]
  if (value.direction === "inbound") args.push("--peer", value.peer_id)
  args.push("--token", value.token)
  return args
}

function redactToken(text, token) {
  var message = String(text || "")
  var secret = String(token || "")
  return secret === "" ? message : message.split(secret).join("[redacted]")
}

function folderError(status) {
  var error = status && status.folder_error
  return status && status.running === true && error && typeof error.token === "string" && error.token !== "" ? error : null
}

function folderErrorText(status, language) {
  var error = folderError(status)
  if (!error) return ""
  var ru = language === "ru"
  var messages = ru ? {
    root_empty: "Папка пуста",
    root_unavailable: "Папка недоступна",
    root_changed: "Папка изменилась",
    commit_failed: "Не удалось записать изменения на диск"
  } : {
    root_empty: "The folder is empty",
    root_unavailable: "The folder is unavailable",
    root_changed: "The folder has changed",
    commit_failed: "Could not safely save changes"
  }
  return messages[error.code] || (ru ? "Папка остановлена" : "Folder stopped")
}

function scanErrorText(status, language) {
  var error = status && status.running === true && status.scan_error
  if (!error) return ""
  var prefix = language === "ru" ? "Ошибка сканирования" : "Scan error"
  var detail = String(error.message || "")
  if (error.path) detail += (detail ? " · " : "") + String(error.path)
  return detail ? prefix + ": " + detail : prefix
}

function confirmArgv(binary, status, action) {
  var error = folderError(status)
  if (!error || (action !== "reset" && action !== "rebind")) return null
  return [String(binary), "folder-confirm", "--action", action, "--token", error.token]
}

// Можно ли сейчас отправить pause/resume. false, если control занят — команду
// отбрасываем, не трогая оптимистичный флаг паузы, — или если resume
// пытается поднять остановленную папку (это делает только reset/rebind).
function pauseDecision(status, controlBusy, pause) {
  if (controlBusy) return { ok: false, reason: "busy" }
  if (!pause && folderError(status)) return { ok: false, reason: "blocked" }
  return { ok: true, reason: "" }
}

// Задержка перед перезапуском watch после обрыва: 3 с → удвоение до 60 с.
function watchRestartDelay(failures) {
  var delay = 3000 * Math.pow(2, Math.max(0, failures))
  return Math.min(60000, delay)
}

// Ошибку невалидного статуса снимает только успешный парс; чужие ошибки
// (их ставят и сбрасывают run/confirmFolder) не трогаем.
function statusErrorAfterParse(currentError) {
  return currentError === "sharedir: invalid status" ? "" : currentError
}

function cliResult(status, operation, exitCode, stderr) {
  var failed = exitCode !== 0
  var message = String(stderr || "Command failed")
  var result = ""
  if (operation === "reset" || operation === "rebind") {
    if (!failed) result = "folder-" + operation + "-success"
    else result = /stale folder confirmation token|\b409\b/i.test(message)
      ? "folder-confirm-stale" : "folder-confirm-failed"
  }
  return {
    status: status,
    lastError: failed ? message : "",
    lastResult: result
  }
}

function incompatiblePeer(peer) {
  return peer.state === "incompatible" || peer.error_code === "protocol_incompatible"
}

function phase(status, active) {
  if (!status || !status.running) return "down"
  if (folderError(status)) return "blocked"
  if (!active) return "paused"
  var peers = status.peers || []
  if (peers.some(incompatiblePeer)) return "incompatible"
  if (peers.length === 0) return "nopeers"
  if (status.syncing) return "syncing"
  return peers.some(function(p) { return p.connected }) ? "synced" : "offline"
}
