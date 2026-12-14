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
  readonly property bool busy: controlProcess.running
  // Сколько подряд раз оборвался watch — из этого растёт backoff рестартов.
  property int _watchFailures: 0

  function apply(line) {
    var text = String(line || "").trim()
    if (text === "") return
    var parsed = Logic.parseStatus(text)
    if (parsed) {
      status = parsed
      // Поток восстановился: снимаем grace и сбрасываем backoff рестартов.
      if (graceTimer.running) graceTimer.stop()
      _watchFailures = 0
      restartTimer.interval = 3000
      // Снимаем только ошибку невалидного статуса — чужие ошибки
      // ставятся и сбрасываются в run/confirmFolder.
      lastError = Logic.statusErrorAfterParse(lastError)
      if (_desiredPaused !== -1 && paused === (_desiredPaused === 1)) _desiredPaused = -1
    } else {
      lastError = "sharedir: invalid status"
    }
  }

  function run(args) {
    if (controlProcess.running) return
    lastError = ""
    lastResult = ""
    controlProcess.command = [binary].concat(args)
    controlProcess.running = true
  }

  function confirmFolder(action) {
    if (!folderError || controlProcess.running || (action !== "reset" && action !== "rebind")) return
    var argv = Logic.confirmArgv(binary, status, action)
    if (!argv) return
    folderAction = action
    lastError = ""
    lastResult = ""
    controlProcess.command = argv
    controlProcess.running = true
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
    if (controlProcess.running) return
    lastError = ""
    controlProcess.command = ["systemctl", "--user", "start", "sharedir.service"]
    controlProcess.running = true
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
    stderr: StdioCollector { id: controlStderr; waitForEnd: true }
    onExited: function(exitCode) {
      var result = Logic.cliResult(root.status, root.folderAction, exitCode, controlStderr.text)
      if (exitCode !== 0) {
        root._desiredPaused = -1
      }
      root.lastError = result.lastError === "Command failed" ? "" : result.lastError.trim()
      root.lastResult = result.lastResult
      root.folderAction = ""
    }
  }
}
