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
