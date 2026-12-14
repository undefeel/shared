# 06 — исправления по итогам ревью

Источник находок: `plan/reviews/06-review.md`. Все MAJOR перепроверены координатором по коду.

Режим этого этапа: работа идёт сабагентами OpenCode (4 зоны с непересекающимися файлами),
координатор интегрирует, ревьюит общий diff и гоняет полную приёмку. Коммиты — после ревью
владельцем. Orca-задачи для этапа не заводятся.

## Задачи

| ID | Зона | Что делается | Находки | Файлы | Статус |
|---|---|---|---|---|---|
| 06-01 | folder | Подключить компакцию журнала в рантайм (idle, между группами, после GC tombstone) + тест | 06-01 (MAJOR) | `internal/folder/*` | done |
| 06-02 | folder | Интент-гигиена кадров мимо группы: append Control/Commit/GC не пишет кадр поверх незачищенного интента + тест цепочки cleanup-fail→ACK→новая группа | 06-03 (MAJOR) | `internal/folder/*` | done |
| 06-03 | folder | Локальная запись/EEXIST в окно группы: откат группы и retryable-ошибка вместо блокировки папки + тест | folder MINOR (apply) | `internal/folder/*` | done |
| 06-04 | folder | GC сирот `.sharedir-tmp-*` при открытии; ошибка fsync пустых родителей после publish не фейлит группу; (опционально) хеширование `OpenVersion` вне `scanMu` | folder MINOR | `internal/folder/*` | done |
| 06-05 | transport | Разделить таймаут long-poll (заголовки) и чтение тела индекса + тест медленного тела | 06-05 (MAJOR) | `internal/transport/*` | done |
| 06-06 | transport | Клиент: 428 → повтор hello вместо ProtocolError; nil-проверки `Server.Folder` по образцу ack.go | transport MINOR | `internal/transport/*` | done |
| 06-07 | relay | Write-deadline на финальные `writeJSON`; отказ от пустого токена (serve + loadRelayState) + тест | relay MINOR | `internal/relay/*`, `cmd/sharedir/relay.go` | done |
| 06-08 | app | Control-сервер стартует до начального скана; `Ctl.do` различает таймаут и «демон не запущен»; CLI `pair` уходит в offline только при явном not running | 06-02 (MAJOR) | `internal/app/*`, `cmd/sharedir/main.go` | done |
| 06-09 | app | Эвикция перманентно фейлящихся записей peer_queue (окно закрывается, поллинг продолжается) + тест | 06-06 (MAJOR) | `internal/app/*` | done |
| 06-10 | app | Пересоздание watcher'а в watchLoop с backoff и логом + тест | 06-07 (MAJOR) | `internal/app/*` | done |
| 06-11 | app | Синхронизация `OnChange`; «полупауза» SetPaused; перезапуск watcher'а в Reload; статус пиров при блокировке; сортировка incoming; nil-день в activity; таймауты/лимиты control-сервера; перевод `incompatible`; README про отдачу файла при паузе | 06-08 + app MINOR | `internal/app/*`, `internal/tray/*`, `cmd/sharedir/tray_linux.go`, `internal/i18n/i18n.go`, `README.md` | done |
| 06-12 | macos | Лог не затирать; backoff и предел респауна; показ `scan_error`; `runCLI` без блокировки MainActor; уникальный `Event.id`; `Snapshot.render` без демона; повторы/лимит в `ControlClient` | 06-04, 06-09 + macos MINOR | `macos/SharedirBar/*`, `macos/tests/*` | done |
| 06-13 | omarchy | Честная оптимистичная пауза (не лгать при занятом controlProcess); очистка `lastError`; backoff рестарта watch; IPv6 без скобок у кандидатов; честный IPC-ответ | 06-10 + omarchy MINOR | `omarchy/sharedir/*` | done |
| 06-14 | deploy | Убрать битую ссылку `Documentation=` из relay-юнита | MINOR | `deploy/sharedir-relay.service` | done (координатор) |

## Отложено (осознанно)

- `OpenVersion` под `scanMu` — только если найдётся безопасный вариант; иначе фикс
  не выполняется (перф, не корректность).
- `relay use/off` lost-update — окно узкое, требует IPC-команды у демона; вне этапа.
- Отладочные тесты недостающих display-веток (макос/омarchy) — вне этапа, UI-логика
  по политике тестируется по желанию.

## Приёмка этапа

`go test -race -count=1 ./...`, `go vet ./...`, `make build`, `make test-macos`,
`make test-omarchy`, `GOOS=linux go vet ./...` — всё зелёное; существующие тесты не ослаблены;
итоговый diff прочитан координатором целиком.
