import QtQuick
import Quickshell
import Quickshell.Io
import "Logic.js" as Logic
import "Strings.js" as S

// Состояние демона sharedir. Держит `sharedir watch`, который печатает
// статус JSON-строкой при каждом изменении, и выполняет команды
// (pause/resume/pair) отдельным процессом.
Item {
  id: root

  property var settings: ({})
  property string lang: "en"

  readonly property string binary: {
    var configured = settings && settings.binary ? String(settings.binary) : ""
    return configured !== "" ? configured : Quickshell.env("HOME") + "/.local/bin/sharedir"
  }

  // Сменили путь в настройках — перезапускаем watch с новым бинарником.
  onBinaryChanged: {
    status = ({ running: false })
    historyEntries = []
    historySelectedId = ""
    historySelectedIdentity = ""
    historyNextCursor = ""
    historyCursorStack = [""]
    historyCursor = ""
    historyRequestSerial += 1
    historyRequested = false
    massCompletedIdentity = ""
    massDecisionResult = ""
    massDecisionError = ""
    historyResult = ""
    historyRestoredName = ""
    historyMessage = ""
    graceTimer.stop()
    _watchFailures = 0
    watchProcess.running = false
    restartTimer.interval = 100
    restartTimer.restart()
  }

  property var status: ({ running: false })
  readonly property bool running: status.running === true
  readonly property var folderError: Logic.folderError(status)
  readonly property var scanError: running ? status.scan_error || null : null
  readonly property bool paused: running && status.paused === true
  readonly property bool incompatible: peers.some(Logic.incompatiblePeer)
  readonly property bool syncing: running && status.syncing === true
  readonly property var peers: status.peers || []
  readonly property var candidates: status.candidates || []
  readonly property var kinds: status.kinds || []
  readonly property var days: status.days || []
  readonly property var recent: status.recent || []
  readonly property var historySummary: Logic.historySummary(status)
  readonly property var historyGeneration: historySummary ? historySummary.generation : -1
  readonly property var massChange: Logic.massChange(status)
  readonly property string massChangeIdentity: Logic.massChangeIdentity(status)
  readonly property bool statusFresh: running && watchProcess.running && !graceTimer.running
  readonly property bool massChangeActionable: Logic.massChangeReady(status) &&
    massCompletedIdentity !== massChangeIdentity
  readonly property bool massChangePending: controlProcess.running && controlOperation === "mass-decision"
  property var historyEntries: []
  property var historyCursorStack: [""]
  property string historyCursor: ""
  property string historyNextCursor: ""
  property string historyFilter: ""
  property int historyRequestSerial: 0
  property string historySelectedId: ""
  property string historySelectedIdentity: ""
  property bool historyRequested: false
  property string historyMessage: ""
  property string historyRestoredName: ""
  property string historyResult: ""
  readonly property var historySelected: {
    for (var i = 0; i < historyEntries.length; i++)
      if (historyEntries[i].id === historySelectedId) return historyEntries[i]
    return null
  }
  readonly property bool historyPending: controlProcess.running &&
    (controlOperation === "history-list" || controlOperation === "history-restore" ||
     controlOperation === "history-delete")
  readonly property bool anyConnected: {
    for (var i = 0; i < peers.length; i++) if (peers[i].connected) return true
    return false
  }

  // Оптимистичная пауза, как у Dropbox: переключатель щёлкает сразу,
  // не дожидаясь следующей строки от watch. -1 — следуем реальности.
  property int _desiredPaused: -1
  readonly property bool active: running && (_desiredPaused === -1 ? !paused : _desiredPaused === 0)

  property string lastError: ""
  property string lastResult: ""
  property string folderAction: ""
  property string controlOperation: ""
  property string controlIdentity: ""
  property string controlCandidateIdentity: ""
  property var controlGeneration: -1
  property string controlToken: ""
  property string controlDecision: ""
  property string massCompletedIdentity: ""
  property string massDecisionResult: ""
  property string massDecisionError: ""
  readonly property bool busy: controlProcess.running
  // Сколько подряд раз оборвался watch — из этого растёт backoff рестартов.
  property int _watchFailures: 0

  function operationErrorText(message, fallback) {
    var text = String(message || "")
    var errors = [
      ["mass_change_stale", "Candidate changed; wait for fresh status and review again"],
      ["mass_change_busy", "Another change is already under review"],
      ["mass_change_conflict", "This exact candidate has already received a result"],
      ["mass_change_peer_unavailable", "Peer unavailable; decision was not consumed"],
      ["mass_change_root_blocked", "Mass approval is waiting for separate folder confirmation"],
      ["mass_change_pending", "Decision pending; not approved or declined"],
      ["mass_change_persistence", "Could not durably record decision; no success reported"],
      ["history_stale", "History generation changed; reload before acting"],
      ["history_capacity", "History capacity reached"],
      ["history_unavailable", "History is unavailable"]
    ]
    for (var i = 0; i < errors.length; i++)
      if (text.indexOf(errors[i][0]) !== -1) return S.t(lang, errors[i][1])
    return text !== "" ? text : S.t(lang, fallback)
  }

  function apply(line) {
    var text = String(line || "").trim()
    if (text === "") return
    var parsed = Logic.parseStatus(text)
    if (parsed) {
      var oldHistory = Logic.historySummary(status)
      var oldMassIdentity = Logic.massChangeIdentity(status)
      status = parsed
      var newMassIdentity = Logic.massChangeIdentity(status)
      var newHistory = Logic.historySummary(status)
      if (!oldHistory || !newHistory || oldHistory.generation !== newHistory.generation) {
        historyRequestSerial += 1
        historyEntries = []
        historySelectedId = ""
        historySelectedIdentity = ""
        historyNextCursor = ""
        historyCursorStack = [""]
        historyCursor = ""
        historyResult = ""
        historyRestoredName = ""
        if (historyRequested)
          historyMessage = S.t(lang, "History generation changed; reload before acting")
      }
      if (oldMassIdentity !== newMassIdentity) {
        massDecisionResult = ""
        massDecisionError = ""
        if (massCompletedIdentity !== "" && massCompletedIdentity !== newMassIdentity)
          massCompletedIdentity = ""
      }
      // Поток восстановился: снимаем grace и сбрасываем backoff рестартов.
      if (graceTimer.running) graceTimer.stop()
      _watchFailures = 0
      restartTimer.interval = 3000
      lastError = Logic.statusErrorAfterParse(lastError)
      if (_desiredPaused !== -1 && paused === (_desiredPaused === 1)) _desiredPaused = -1
    } else {
      lastError = "sharedir: invalid status"
    }
  }

  function startControl(argv, operation, identity, generation, token) {
    if (controlProcess.running) return false
    controlOperation = operation || "command"
    if (controlOperation === "mass-decision") massDecisionResult = ""
    controlIdentity = identity || ""
    controlCandidateIdentity = ""
    controlGeneration = generation === undefined ? -1 : generation
    controlToken = String(token || "")
    controlDecision = ""
    lastError = ""
    lastResult = ""
    controlProcess.command = argv
    controlProcess.running = true
    return true
  }

  function run(args) {
    return startControl([binary].concat(args), "command", "", -1, "")
  }

  function confirmFolder(action) {
    if (!folderError || controlProcess.running || (action !== "reset" && action !== "rebind")) return
    var argv = Logic.confirmArgv(binary, status, action)
    if (!argv) return
    folderAction = action
    startControl(argv, "folder-confirm", "", -1, folderError.token)
  }

  function clearHistorySelection() {
    historySelectedId = ""
    historySelectedIdentity = ""
  }

  function requestHistoryPage(cursor) {
    if (controlProcess.running) return false
    if (!statusFresh) {
      historyMessage = S.t(lang, "The status stream is reconnecting; wait before deciding")
      return false
    }
    var summary = historySummary
    if (!summary) {
      historyMessage = S.t(lang, "History is unavailable on this daemon")
      return false
    }
    var pageCursor = String(cursor || "")
    var argv = Logic.historyListArgv(binary, status, pageCursor, historyFilter)
    if (!argv) {
      historyMessage = S.t(lang, "History is unavailable on this daemon")
      return false
    }
    historyRequested = true
    historyCursor = pageCursor
    historyMessage = ""
    historyEntries = []
    clearHistorySelection()
    return startControl(argv, "history-list",
      Logic.historyListIdentity(summary.generation, pageCursor, historyFilter), summary.generation, "")
  }

  function loadHistory(filterName) {
    if (controlProcess.running) return false
    if (!statusFresh || !historySummary) {
      historyMessage = S.t(lang, !statusFresh
        ? "The status stream is reconnecting; wait before deciding"
        : "History is unavailable on this daemon")
      return false
    }
    historyRequestSerial += 1
    historyResult = ""
    historyRestoredName = ""
    historyFilter = String(filterName || "")
    historyCursorStack = [""]
    historyNextCursor = ""
    return requestHistoryPage("")
  }

  function nextHistoryPage() {
    if (controlProcess.running || historyNextCursor === "") return false
    historyRequestSerial += 1
    historyResult = ""
    historyRestoredName = ""
    var next = historyNextCursor
    if (!requestHistoryPage(next)) return false
    historyCursorStack = historyCursorStack.concat([next])
    return true
  }

  function previousHistoryPage() {
    if (controlProcess.running || historyCursorStack.length <= 1) return false
    historyRequestSerial += 1
    historyResult = ""
    historyRestoredName = ""
    var previousStack = historyCursorStack.slice(0, historyCursorStack.length - 1)
    if (!requestHistoryPage(previousStack[previousStack.length - 1])) return false
    historyCursorStack = previousStack
    return true
  }

  function selectHistoryEntry(entry) {
    if (controlProcess.running || !statusFresh || !historySummary) return false
    var identity = Logic.historyEntryIdentity(entry, historySummary.generation)
    if (identity === "") return false
    var found = false
    for (var i = 0; i < historyEntries.length; i++)
      if (historyEntries[i].id === entry.id && Logic.historyEntryIdentity(historyEntries[i], historySummary.generation) === identity)
        found = true
    if (!found) return false
    historyRequestSerial += 1
    historySelectedId = entry.id
    historySelectedIdentity = identity
    historyResult = ""
    historyRestoredName = ""
    return true
  }

  function restoreHistory(variant) {
    if (controlProcess.running) return false
    if (!statusFresh) {
      historyMessage = S.t(lang, "The status stream is reconnecting; wait before deciding")
      return false
    }
    if (!historySelected || !historySummary) {
      historyMessage = S.t(lang, "History generation changed; reload before acting")
      return false
    }
    var argv = Logic.historyRestoreArgv(binary, status, historySelected, variant, historySelectedIdentity)
    if (!argv) {
      historyMessage = S.t(lang, "History generation changed; reload before acting")
      return false
    }
    historyRequestSerial += 1
    historyMessage = ""
    historyResult = ""
    historyRestoredName = ""
    return startControl(argv, "history-restore", historySelectedIdentity, historySummary.generation, "")
  }

  function deleteHistory() {
    if (controlProcess.running) return false
    if (!statusFresh) {
      historyMessage = S.t(lang, "The status stream is reconnecting; wait before deciding")
      return false
    }
    if (!historySelected || !historySummary) {
      historyMessage = S.t(lang, "History generation changed; reload before acting")
      return false
    }
    var argv = Logic.historyDeleteArgv(binary, status, historySelected, historySelectedIdentity)
    if (!argv) {
      historyMessage = S.t(lang, "History generation changed; reload before acting")
      return false
    }
    historyRequestSerial += 1
    historyMessage = ""
    historyResult = ""
    historyRestoredName = ""
    return startControl(argv, "history-delete", historySelectedIdentity, historySummary.generation, "")
  }

  function decideMassChange(decision, expectedIdentity) {
    if (!statusFresh) {
      massDecisionError = S.t(lang, "The status stream is reconnecting; wait before deciding")
      return false
    }
    var argv = Logic.massChangeArgv(binary, status, decision, expectedIdentity)
    if (!argv) {
      massDecisionError = S.t(lang, "Candidate changed; wait for fresh status and review again")
      return false
    }
    if (massCompletedIdentity === expectedIdentity) {
      massDecisionError = S.t(lang, "This exact candidate has already received a result")
      return false
    }
    var candidateIdentity = Logic.massChangeCandidateIdentity(status)
    var started = startControl(argv, "mass-decision", expectedIdentity, -1, massChange.token)
    if (started) {
      controlDecision = decision
      controlCandidateIdentity = candidateIdentity
      massDecisionError = ""
    }
    return started
  }

  function setPaused(on) {
    // Занятость проверяем ДО установки _desiredPaused: иначе переключатель
    // показывает «Paused», хотя команда не ушла и синхронизация работает.
    // Resume does not lift a stopped folder: only reset/rebind confirmation does.
    var decision = Logic.pauseDecision(status, controlProcess.running, on)
    if (!decision.ok) {
      if (decision.reason === "busy") lastError = S.t(lang, "Command not sent: control is busy")
      return false
    }
    _desiredPaused = on ? 1 : 0
    run([on ? "pause" : "resume"])
    return true
  }

  function toggle() { setPaused(active) }
  function pair(id) { run(["pair", id]) }

  // Через controlProcess, чтобы ошибка (например, сервис не установлен) попала в lastError.
  function startDaemon() {
    startControl(["systemctl", "--user", "start", "sharedir.service"], "start", "", -1, "")
  }

  function finishControl(exitCode) {
    var operation = controlOperation
    var identity = controlIdentity
    var candidateIdentity = controlCandidateIdentity
    var generation = controlGeneration
    var token = controlToken
    var decision = controlDecision
    var stdout = controlStdout.text
    var stderr = Logic.redactToken(controlStderr.text, token).trim()
    controlOperation = ""
    controlIdentity = ""
    controlCandidateIdentity = ""
    controlGeneration = -1
    controlToken = ""
    controlDecision = ""

    if (operation === "mass-decision") {
      if (!Logic.massChangeResponseMatches(status, identity, candidateIdentity, decision)) return
      if (exitCode === 0) {
        massCompletedIdentity = Logic.massChangeIdentity(status)
        massDecisionResult = decision === "approve" ? "mass-change-approved" : "mass-change-declined"
      } else {
        massDecisionError = operationErrorText(stderr, "Decision failed; no success was reported")
      }
      return
    }

    if (operation === "history-list") {
      var summary = historySummary
      var currentIdentity = summary
        ? Logic.historyListIdentity(summary.generation, historyCursor, historyFilter) : ""
      if (currentIdentity !== identity || !summary || summary.generation !== generation) return
      if (exitCode !== 0) {
        historyMessage = operationErrorText(stderr, "History list could not be read")
        return
      }
      var page = Logic.parseHistoryPage(stdout, generation)
      if (!page) {
        historyMessage = S.t(lang, "History list could not be read")
        return
      }
      historyEntries = page.entries
      historyNextCursor = page.next_cursor
      historyMessage = historyEntries.length === 0 ? S.t(lang, "No history versions") : ""
      return
    }

    if (operation === "history-restore" || operation === "history-delete") {
      var selected = historySelected
      var currentHistory = historySummary
      if (!currentHistory || currentHistory.generation !== generation ||
          Logic.historyEntryIdentity(selected, currentHistory.generation) !== identity) return
      if (exitCode !== 0) {
        historyMessage = operationErrorText(stderr,
          operation === "history-restore" ? "Restore failed" : "History deletion failed")
        return
      }
      if (operation === "history-restore") {
        var restoredName = Logic.historyRestoreName(stdout, exitCode)
        if (restoredName === "") {
          historyMessage = S.t(lang, "Restore failed")
          return
        }
        historyRestoredName = restoredName
        historyResult = "history-restored"
      } else {
        if (!Logic.historyDeleteSucceeded(stdout, exitCode)) {
          historyMessage = S.t(lang, "History deletion failed")
          return
        }
        historyResult = "history-deleted"
      }
      clearHistorySelection()
      historyEntries = []
      historyCursorStack = [""]
      historyCursor = ""
      historyNextCursor = ""
      historyMessage = ""
      var refreshSerial = historyRequestSerial
      var refreshGeneration = currentHistory.generation
      var refreshFilter = historyFilter
      Qt.callLater(function() {
        if (root.historyRequestSerial !== refreshSerial ||
            root.historyFilter !== refreshFilter ||
            !root.historySummary || root.historySummary.generation !== refreshGeneration) return
        root.requestHistoryPage("")
      })
      return
    }

    var result = Logic.cliResult(status, folderAction, exitCode, stderr)
    if (exitCode !== 0) _desiredPaused = -1
    lastError = result.lastError === "Command failed" ? "" : result.lastError
    lastResult = result.lastResult
    folderAction = ""
  }

  function openFolder() {
    if (status.folder) Quickshell.execDetached(["xdg-open", status.folder])
  }

  function revealFile(name) {
    if (!status.folder || !name) return
    var parts = (status.folder + "/" + name).split("/")
    for (var i = 0; i < parts.length; i++) parts[i] = encodeURIComponent(parts[i])
    Quickshell.execDetached(["uwsm-app", "--", "nautilus", "--select", "file://" + parts.join("/")])
  }

  function copyId(pretty) {
    Quickshell.execDetached(["wl-copy", pretty])
  }

  Process {
    id: watchProcess
    command: [root.binary, "watch"]
    running: true
    stdout: SplitParser { onRead: function(data) { root.apply(data) } }
    onExited: function(exitCode) {
      // Бинарника нет или поток оборвался. Статус сразу не сбрасываем:
      // держим прошлое состояние ~5 с (grace), чтобы панель не мигала
      // при коротком обрыве; перезапускаем с нарастающим backoff.
      if (root.status.running === true) graceTimer.restart()
      else root.status = ({ running: false })
      restartTimer.interval = Logic.watchRestartDelay(root._watchFailures)
      root._watchFailures += 1
      restartTimer.restart()
    }
  }

  // Кратковременный обрыв watch: статус остаётся прежним, пока таймер жив.
  Timer {
    id: graceTimer
    interval: 5000
    onTriggered: root.status = ({ running: false })
  }

  Timer {
    id: restartTimer
    interval: 3000
    onTriggered: watchProcess.running = true
  }

  Process {
    id: controlProcess
    running: false
    command: []
    stdout: StdioCollector { id: controlStdout; waitForEnd: true }
    stderr: StdioCollector { id: controlStderr; waitForEnd: true }
    onExited: function(exitCode) { root.finishControl(exitCode) }
  }
}
