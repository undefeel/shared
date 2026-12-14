# Ревью этапа 06 (2026-11-12)

Fresh-раунд после этапов 04–05. Метод: четыре ревьюера по зонам (folder; transport/relay/discovery;
app/cmd; macos/omarchy), каждая MAJOR-находка перепроверена координатором по исходникам.
Проверки на момент ревью: `go build`, `go vet`, `go test -race ./...` (все пакеты), `make test-macos`
(9/9), `make test-omarchy` (13/13) — зелёные; рабочее дерево чистое. Правки не вносились.

Пересечения с этапом 01 практически нет — старые находки закрыты этапами 02–03.

## MAJOR (перепроверены по коду)

| ID | Зона | Суть | Место |
|---|---|---|---|
| 06-01 | folder | Компакция журнала не подключена: `needsCompaction()`/`compact()` вызываются только из тестов, `index.log` растёт неограниченно; README обещает сжатие на 8 МиБ/4096 изменений | `store_compact.go:13,35` |
| 06-02 | app | Control-сокет слушается до синхронного `Scan()` (bind на ~173, `Serve(ctl)` на ~228): в окно скана `pair` ловит таймаут → `PairOffline` пишет конфиг в обход демона → следующий `Save` демона стирает сопряжение | `daemon.go:173→228`, `main.go:294–297` |
| 06-03 | folder | Сбой cleanup после успешного коммита группы логируется, но кадры ACK/скана (`appendControlLocked`, `persistStore`) пишутся без проверки интента и обгоняют его Generation → «pending intent requires recovery», после рестарта `Open` падает навсегда до ручного удаления `intent.json` | `group_commit.go:167–170`, `peerstate.go:41–49`, `index.go:498–501` |
| 06-04 | macos | `createFile(atPath:contents:nil)` усекает существующий `~/Library/Logs/sharedir.log` при каждом старте демона (условие с `\|\|` всегда истинно) | `Store.swift:339` |
| 06-05 | transport | Общий `WithTimeout(70 с)` в `IndexSince` покрывает и long-poll, и чтение тела до 512 MiB: большой baseline через медленный канал/relay не дочитывается, вечный цикл повторов | `transport.go:464` |
| 06-06 | app | Перманентно фейлящаяся запись (битый/злой индекс: invalid hash/size/name) навсегда держит `remaining > 0` → `canPoll` false → поллинг пира не возобновляется до рестарта | `peer_queue.go:154–165,259` |
| 06-07 | app | Потеря watcher'а (overflow fsnotify/FSEvents) не восстанавливается и не логируется: вечные полные сканы каждые 60 с | `daemon.go:278–289` |
| 06-08 | app/tray | Data race на `Daemon.OnChange`: `Run` стартует в горутине, поле присваивается позже в `tray.Run` без синхронизации; `changed()` читает из многих горутин | `tray_linux.go`, `tray.go:100` |
| 06-09 | macos | Цикл респауна демона: любая ошибка опроса (в т.ч. >5 с таймаут) → спавн нового процесса, без различения «поднимается»/«не может» | `Store.swift:259–261,332–351` |
| 06-10 | omarchy | «Оптимистичная пауза»: `run()` молча выходит при занятом `controlProcess`, флаг `_desiredPaused` не сбрасывается — виджет показывает «Paused» при работающей синхронизации | `Service.qml:66–72,85–91` |

## MINOR (подтверждены)

- folder: EEXIST входящего имени при неиндексированном локальном файле и локальная правка в окно
  группы блокируют папку до рестарта (`apply.go:547–549,619`); откат незакоммиченной группы оставляет
  новые файлы на диске (`group_recovery.go:99–103`); `.sharedir-tmp-*` не вычищаются после краха
  (`delta.go:94`, `reuse.go:74`, `apply.go:462,663`); ошибка fsync пустых родителей после успешного
  publish фейлит группу в отчётности (`apply_group.go:183–195`); `OpenVersion` хеширует весь файл под
  `scanMu` (`read.go:28–64`).
- transport: hello-сессии вытесняются псевдослучайно, живой пир получает 428 → ложный
  `incompatible` на 60 с (`transport.go:190–200,385–391`); `Server.Folder` без nil-проверки в
  index/file/files/delta при проверенном в ack nil-контракте (`transport.go:219,241`, `files.go:35`,
  `delta.go:78`).
- relay: финальные `writeJSON` без write-deadline — возможное зависание слотов туннелей
  (`server.go:311–315`); пустой токен в `relay.json` открывает relay всем
  (`server.go:184`, `cmd/sharedir/relay.go:42–56`).
- app: «полупауза» при неудачном `Save` (`daemon.go:384–405`); `Reload` оставляет демон без watcher'а
  (`daemon.go:930–940`); при блокировке папки пиры остаются «connected/synced» (`daemon.go:336–344`);
  кандидаты `incoming` в произвольном порядке (`daemon.go:834–838`); `flush` паникует на nil-дне из
  битого `activity.json` (`activity.go:112–118`); control-сервер без таймаутов и лимитов тела
  (`control.go:84–137`); `incompatible` не переведён на русский (`i18n.go:24–33`); CLI-`Ctl.do`
  сваливает таймауты в `ErrNotRunning` (`control.go:159–179`).
- macos: `scan_error` не показывается в меню; `runCLI` блокирует MainActor и не читает stdout
  (`Store.swift:362`); ключи перевода покрывают 3 ошибки из множества; коллизии `Event.id`
  (`Store.swift:91`); отладочный `Snapshot.render` может поднять демон; демона не останавливает
  crash приложения; `ControlClient.send` без повтора частичной записи и лимита буфера.
- omarchy: `lastError = "sharedir: invalid status"` никогда не очищается (`Service.qml:62`);
  рестарт watch без backoff и с миганием статуса (`Service.qml:124–138`); IPv6-адреса кандидатов с
  квадратными скобками (`Widget.qml:588`); IPC `pause|resume` отвечает «ok» безусловно.
- прочее: битая ссылка `Documentation=` в `deploy/sharedir-relay.service`; `identity`/`tray` без
  тестов, `relay` — один тест-файл.

## Сильные стороны

folder: двухфазный G1–G5 с интентом до мутаций, CoW-захват с dev/ino, `renameNoReplace`, kill-тесты
crash-матрицы; tombstone-GC корректен. Сеть: пиннинг сертификата по SHA-256 на обеих сторонах,
сквозной mTLS через relay, лимиты всех размеров до аллокации, gzip-бомбы отсечены, path traversal
закрыт; IPC без shell-инъекций. app: дисциплина блокировок с тестами контрактов; локализация
целостна на обеих платформах.

Полные отчёты ревьюеров — в сессии координатора (OpenCode, 2026-11-12).
