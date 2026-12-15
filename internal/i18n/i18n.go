// Package i18n — переводы для CLI и Linux-трея. Базовый язык английский,
// русский включается локалью (LC_ALL, LC_MESSAGES, LANG начинаются с "ru").
package i18n

import (
	"fmt"
	"os"
	"strings"
)

// Lang возвращает "ru" или "en" по переменным локали в порядке приоритета POSIX.
func Lang() string {
	for _, v := range []string{"LC_ALL", "LC_MESSAGES", "LANG"} {
		if val := os.Getenv(v); val != "" {
			if strings.HasPrefix(val, "ru") {
				return "ru"
			}
			return "en"
		}
	}
	return "en"
}

const HistoryHelp = `History commands:
  history list --generation N [--limit 50] [--cursor CURSOR] [--name NAME] [--json]
  history restore --generation N --id ID --variant original|snapshot [--json]
  history delete --generation N --id ID --confirm [--json]

Deletion permanently removes both retained versions. An open file descriptor may still
write late changes. Use the generation shown by list; zero is a valid generation.`

const MassChangeHelp = `A decision applies only on this device to the exact displayed set:
  mass-change approve --direction outbound --token TOKEN [--wait 300s] [--json]
  mass-change decline --direction outbound --token TOKEN [--wait 300s] [--json]
  mass-change approve --direction inbound --peer PEER_ID --token TOKEN [--wait 300s] [--json]
  mass-change decline --direction inbound --peer PEER_ID --token TOKEN [--wait 300s] [--json]

Only awaiting_decision accepts a decision. HTTP 202 means revalidation, not success.
--wait 0 prints pending and exits nonzero; it never reports approval or decline.`

var ru = map[string]string{
	// Состояния пира (коды из app.State*).
	"searching":    "поиск",
	"not_found":    "не найден в сети",
	"offline":      "нет связи",
	"syncing":      "синхронизация",
	"synced":       "синхронизировано",
	"retry":        "не удалось: %d, повтор",
	"paused":       "пауза",
	"peer_paused":  "пир на паузе",
	"incompatible": "несовместим",
	"invalid peer index; retrying automatically": "некорректный индекс пира; повтор автоматически",

	// Типы файлов.
	"video":   "Видео",
	"images":  "Изображения",
	"docs":    "Документы",
	"audio":   "Аудио",
	"archive": "Архивы",
	"code":    "Код",
	"other":   "Прочее",

	// sharedir status.
	"Folder is blocked": "Папка остановлена",
	"Logical write accounting (current Folder/activity lifetime; not physical SSD/NAND writes):": "Логический учёт записей (срок жизни Folder/активности; не запись SSD/NAND):",
	"Logical write total: %d B": "Логические записи всего: %d Б",
	"Actual content writes: staging=%d B, clone fallback=%d B, delta patches=%d B, history materialization=%d B":                                                    "Фактические записи содержимого: временные файлы=%d Б, копии fallback=%d Б, патчи delta=%d Б, материализация истории=%d Б",
	"CoW clone logical bytes (not writes; excluded): %d B":                                                                                                          "Логический размер CoW-клонов (это не запись; не входит в итог): %d Б",
	"Persistence and activity: index/snapshot=%d B, journal=%d B, intent=%d B, history metadata=%d B, mass decision=%d B, activity=%d B (%d attempts, %d failures)": "Хранение и активность: индекс/снимок=%d Б, журнал=%d Б, намерение=%d Б, метаданные истории=%d Б, решение массового изменения=%d Б, активность=%d Б (попыток: %d, ошибок: %d)",
	"Received payload: single=%d B, batch=%d B, delta=%d B; estimated network savings=%d B (excluded)":                                                              "Полученная полезная нагрузка: одиночная=%d Б, пачки=%d Б, delta=%d Б; оценка экономии сети=%d Б (не входит в итог)",
	"Flush calls: fsync=%d, fullsync=%d, barrier fsync=%d, failures=%d; durable groups=%d":                                                                          "Сбросы: fsync=%d, fullsync=%d, barrier fsync=%d, ошибок=%d; долговечных групп=%d",
	"Confirm with: sharedir folder-confirm --action reset|rebind --token %s":                                                                                        "Подтвердите: sharedir folder-confirm --action reset|rebind --token %s",
	"Last scan failed (%s): %s":                  "Последний скан не удался (%s): %s — локальные изменения не отправляются",
	"Sync is paused (sharedir resume)":           "⏸  синхронизация на паузе (sharedir resume)",
	"Folder: %s (%d files, %.1f MB)":             "Папка: %s (%d файлов, %.1f МБ)",
	"Paired devices:":                            "Сопряжённые устройства:",
	"none":                                       "нет",
	"Found, not paired (add: sharedir pair ID):": "Найдены, но не сопряжены (добавить: sharedir pair ID):",
	"(incoming)":                                 "(входящее)",
	"daemon is not running":                      "демон не запущен",
	"daemon is not responding":                   "демон не отвечает",

	// Ошибки управляющего API — их же переводит приложение macOS.
	"invalid device ID":            "некорректный ID устройства",
	"that is this device's own ID": "это ID этого же устройства",
	"no such paired device":        "такого устройства нет среди сопряжённых",

	// Локальная история и согласование массовых изменений.
	HistoryHelp: `Команды локальной истории:
  history list --generation N [--limit 50] [--cursor CURSOR] [--name NAME] [--json]
  history restore --generation N --id ID --variant original|snapshot [--json]
  history delete --generation N --id ID --confirm [--json]

Удаление необратимо удаляет обе сохранённые версии; открытый дескриптор файла
может записать поздние изменения. Указывайте поколение из списка; 0 — допустимое значение.`,
	MassChangeHelp: `Решение касается только этого устройства и точного показанного набора:
  mass-change approve --direction outbound --token TOKEN [--wait 300s] [--json]
  mass-change decline --direction outbound --token TOKEN [--wait 300s] [--json]
  mass-change approve --direction inbound --peer PEER_ID --token TOKEN [--wait 300s] [--json]
  mass-change decline --direction inbound --peer PEER_ID --token TOKEN [--wait 300s] [--json]

Ожидается только состояние awaiting_decision. HTTP 202 означает проверку, не успех;
--wait 0 печатает pending и возвращает ошибку, а не подтверждение.`,
	"Manage retained local file history with an explicit generation.":                                     "Просматривать локальную историю с явным указанием поколения.",
	"Approve or decline one exact pending mass-change set.":                                               "Разрешить или отклонить один точный ожидающий набор изменений.",
	"History generation is required, including generation zero.":                                          "Требуется поколение истории, в том числе допустимый номер 0.",
	"Invalid history list query.":                                                                         "Некорректный запрос списка истории.",
	"Restore requires a canonical ID and --variant original|snapshot.":                                    "Для восстановления нужны канонический ID и --variant original|snapshot.",
	"Delete requires a canonical history ID.":                                                             "Для удаления нужен канонический ID истории.",
	"Deletion requires explicit --confirm after reviewing the entry, both versions, and late-write risk.": "Для удаления задайте --confirm после проверки записи, обеих версий и риска поздней записи.",
	"Unknown history action.":                                                                             "Неизвестная команда истории.",
	"Unknown mass-change action.":                                                                         "Неизвестное действие массового изменения.",
	"Invalid command flags.":                                                                              "Некорректные флаги команды.",
	"Invalid direction or wait duration.":                                                                 "Некорректное направление или длительность ожидания.",
	"Peer identity must match the decision direction.":                                                    "ID пира должен соответствовать направлению решения.",
	"A valid decision token is required.":                                                                 "Требуется корректный токен решения.",
	"Candidate changed; refresh status and review the current decision.":                                  "Набор изменился; обновите статус и проверьте текущее решение.",
	"The terminal decision included an error code.":                                                       "В окончательном результате указан код ошибки.",
	"Decision request %s is still pending; it is not approved or declined.":                               "Запрос решения %s ещё выполняется; решение не принято и не отклонено.",
	"Decision request %s: %s":                                                                             "Результат запроса %s: %s",
	"Mass-change decision for %s":                                                                         "Решение о массовом изменении для %s",
	"local device":                                                                                        "этого устройства",
	"State: %s":                                                                                           "Состояние: %s",
	"Changes: %d deletes, %d replacements of %d existing files":                                           "Изменения: удалений — %d, замен — %d из %d существующих файлов",
	"Reason: %s":                                     "Причина: %s",
	"Delete examples:":                               "Примеры удаления:",
	"Replacement examples:":                          "Примеры замены:",
	"Decision token: %s":                             "Токен решения: %s",
	"Approve command: %s --token %s":                 "Разрешить: %s --token %s",
	"Decline command: %s --token %s":                 "Отклонить: %s --token %s",
	"additional examples omitted":                    "остальные примеры не показаны",
	"History generation %d: %d entries":              "Поколение истории %d: записей — %d",
	"No history entries.":                            "Записей истории нет.",
	"More entries; continue with --cursor %s":        "Есть ещё записи; продолжите с --cursor %s",
	"Restored as %s; it is a new synchronized file.": "Восстановлено как %s; это новый синхронизируемый файл.",
	"Deleted both retained versions for %s; an open descriptor can still write late changes.": "Обе сохранённые версии %s удалены; открытый дескриптор всё ещё может записать поздние изменения.",
	"History: %d versions, %s used of %s; %s free, %s reserved (generation %d).":              "История: версий — %d, занято %s из %s; свободно %s, резерв %s (поколение %d).",
	"History is blocked (%s): %s":                   "История заблокирована (%s): %s",
	"History usage is unavailable (generation %d).": "Данные об истории недоступны (поколение %d).",
	"History observation unavailable: %s":           "Состояние истории недоступно: %s",
	"History status is unavailable or invalid.":     "Состояние истории недоступно или некорректно.",
	"Mass-change decision (%s) for %s":              "Решение о массовом изменении (%s) для %s",
	"outbound":                                      "исходящее",
	"inbound":                                       "входящее",
	"%d bytes":                                      "%d байт",
	"%.1f MiB":                                      "%.1f МиБ",
	"protected":                                     "защищено",
	"original and snapshot available":               "доступны original и snapshot",
	"original only; no pre-change snapshot":         "только original; снимка до изменения нет",
	"deleted":                                       "удалено",
	"replaced":                                      "заменено",
	"awaiting_decision":                             "ожидает решения",
	"approval_requested":                            "проверяется",
	"approved_waiting_root_confirmation":            "разрешено, ожидает подтверждения папки",
	"applying":                                      "применяется",
	"declined":                                      "отклонено",
	"stale":                                         "устарело",
	"interrupted_apply":                             "применение прервано",
	"waiting_for_history":                           "ожидает истории",
	"approved":                                      "разрешено",
	"pending":                                       "ожидает",
	"blocked":                                       "заблокировано",
	"history_invalid":                               "Некорректный запрос истории.",
	"history_stale":                                 "Запись истории устарела; обновите список.",
	"history_capacity":                              "Для операции недостаточно места в истории.",
	"history_unavailable":                           "История временно недоступна.",
	"history_path_limit":                            "достигнут лимит версий для файла",
	"history_free_floor":                            "недостаточно свободного места",
	"history_collision":                             "обнаружен конфликт каталога истории",
	"mass_change_invalid":                           "Некорректный запрос решения массового изменения.",
	"mass_change_stale":                             "Набор изменился; обновите статус и решите снова.",
	"mass_change_conflict":                          "Для этого токена уже существует несовместимое решение.",
	"mass_change_declined":                          "Этот точный набор отклонён и остаётся заблокированным.",
	"mass_change_busy":                              "Другое массовое изменение уже ожидает решения.",
	"mass_change_root_blocked":                      "Папка заблокирована; требуется отдельное подтверждение корня.",
	"mass_change_peer_unavailable":                  "Пир недоступен; решение не принято.",
	"mass_change_persistence":                       "Не удалось надёжно сохранить решение.",
	"mass_change_pending":                           "Решение ещё проверяется и не считается успешным.",
	"mass_change_blocked":                           "Изменение заблокировано; разрешение не выдано.",
	"control_unsupported":                           "Эта команда не поддерживается запущенным демоном.",
	"control_unexpected_status":                     "Демон вернул неожиданный HTTP-статус.",
	"control_invalid_response":                      "Ответ управляющего API отсутствует или некорректен.",
	"control_not_running":                           "Демон не запущен.",
	"control_unresponsive":                          "Демон не отвечает.",
	"control_error":                                 "Ошибка управляющего API.",
	"control_http_error":                            "Ошибка управляющего API.",

	// sharedir relay.
	"relay off": "relay выключен",
	"relay on: devices will connect through it when not on the same network": "relay включён: устройства в разных сетях будут соединяться через него",
	"relay is not configured": "relay не настроен",

	// Трей.
	"no paired devices":   "нет сопряжённых устройств",
	"syncing…":            "синхронизация…",
	"Open folder":         "Открыть папку",
	"Copy my ID":          "Скопировать мой ID",
	"Add device":          "Добавить устройство",
	"Nobody found":        "Никого не найдено",
	"incoming connection": "входящее подключение",
	"Quit":                "Выход",
	"%d files, %s":        "%d файлов, %s",
	"Compare this ID with the one shown on that device: %s": "Сверьте ID с тем, что показывает то устройство: %s",
	"History":                    "История",
	"History status unavailable": "Состояние истории недоступно",
	"Show history":               "Показать историю",
	"Select this entry":          "Выбрать эту запись",
	"Previous history page":      "Предыдущая страница истории",
	"Next history page":          "Следующая страница истории",
	"Select a history entry to see its actions.":              "Выберите запись истории, чтобы увидеть действия.",
	"Prepare restore of original as a new synchronized copy…": "Подготовить восстановление original как новой синхронизируемой копии…",
	"Prepare restore of snapshot as a new synchronized copy…": "Подготовить восстановление snapshot как новой синхронизируемой копии…",
	"Prepare permanent deletion…":                             "Подготовить безвозвратное удаление…",
	"Confirm restore as a new synchronized copy":              "Подтвердить восстановление новой синхронизируемой копии",
	"Cancel restore": "Отменить восстановление",
	"Both retained variants are removed. Open files may still write late changes.": "Удаляются обе сохранённые версии. Открытые файлы могут получить поздние изменения.",
	"Confirm permanent deletion":     "Подтвердить безвозвратное удаление",
	"Cancel deletion":                "Отменить удаление",
	"Mass change":                    "Массовое изменение",
	"Mass-change status unavailable": "Состояние массового изменения недоступно",
	"Decision applies only on this device to the exact set shown.":                     "Решение касается только этого устройства и показанного набора.",
	"Review exact set and approve on this device…":                                     "Проверить точный набор и разрешить на этом устройстве…",
	"Review exact set and decline on this device…":                                     "Проверить точный набор и отклонить на этом устройстве…",
	"Confirm approval for this exact set":                                              "Подтвердить разрешение этого набора",
	"Confirm decline; this set stays blocked until corrected":                          "Подтвердить отказ; набор останется заблокированным до исправления",
	"Stop waiting; decision may still finish (do not retry)":                           "Остановить ожидание; решение ещё может завершиться (не повторять)",
	"Decision submitted; checking terminal result. HTTP 202 is pending, not success.":  "Решение отправлено; проверяется итог. HTTP 202 означает ожидание, не успех.",
	"History actions are unavailable until status is refreshed.":                       "Действия истории недоступны до обновления состояния.",
	"Another operation is in progress.":                                                "Выполняется другая операция.",
	"Loading history page…":                                                            "Загрузка страницы истории…",
	"History page %d · generation %d":                                                  "Страница истории %d · поколение %d",
	"History page loaded: %d entries.":                                                 "Страница истории загружена: записей — %d.",
	"History request failed: %s":                                                       "Не удалось получить историю: %s",
	"History selection expired; review the entry again.":                               "Выбор устарел; снова проверьте запись.",
	"History generation changed; review the page again.":                               "Поколение истории изменилось; снова проверьте страницу.",
	"History result uncertain; may be sent. Verify before retrying.":                   "Результат действия с историей неизвестен: запрос мог быть отправлен. Проверьте историю перед повтором.",
	"History is blocked: %s — %s":                                                      "История заблокирована: %s — %s",
	"History is not exposed by this daemon.":                                           "Этот демон не предоставляет историю.",
	"History list is loaded only when requested; daemon status uses a cached summary.": "Список истории загружается только по запросу; демон хранит кэшированную сводку.",
	"History unavailable while the daemon is offline.":                                 "История недоступна, пока демон не отвечает.",
	"History usage unavailable (generation %d).":                                       "Данные об истории недоступны (поколение %d).",
	"History: %d versions · %s used / %s; %s free · %s reserve (generation %d).":       "История: версий — %d · занято %s из %s; свободно %s · резерв %s (поколение %d).",
	"Last scan failed":                                 "Последнее сканирование не удалось",
	"snapshot available":                               "есть снимок",
	"no pre-change snapshot":                           "нет снимка до изменения",
	"Select a current history entry first.":            "Сначала выберите актуальную запись истории.",
	"Selected: %s":                                     "Выбрано: %s",
	"Create a new synchronized copy from %s (%s)?":     "Создать новую синхронизируемую копию из %s (%s)?",
	"Permanently delete both retained versions of %s?": "Безвозвратно удалить обе сохранённые версии %s?",
	"This cannot be undone; an open descriptor can still write late changes.": "Это нельзя отменить; открытый дескриптор ещё может записать поздние изменения.",
	"History action failed: %s":                                       "Действие с историей не выполнено: %s",
	"Mass-change status unavailable while the daemon is offline.":     "Состояние массового изменения недоступно, пока демон не отвечает.",
	"Mass-change status is not exposed by this daemon.":               "Этот демон не предоставляет состояние массового изменения.",
	"Mass-change review · %s · %s":                                    "Проверка массового изменения · %s · %s",
	"Peer / direction: %s · %s":                                       "Пир / направление: %s · %s",
	"This device":                                                     "Это устройство",
	"Deletes: %d":                                                     "Удаления: %d",
	"Replacements: %d":                                                "Замены: %d",
	"Baseline: %d files":                                              "Базовый набор: файлов — %d",
	"Examples unavailable":                                            "Примеры отсутствуют",
	"%s; %d additional examples omitted":                              "%s; не показано ещё примеров: %d",
	"%s: %s":                                                          "%s: %s",
	"Only an awaiting decision can be reviewed.":                      "Рассмотреть можно только ожидающее решение.",
	"Proposal changed or expired; review the current exact set.":      "Набор изменился или устарел; проверьте текущий набор.",
	"Exact set: %d deletions, %d replacements; local to this device.": "Точный набор: удалений — %d, замен — %d; только на этом устройстве.",
	"Decline keeps this exact set blocked until corrected.":           "После отказа этот набор останется заблокированным до исправления.",
	"Stopped waiting. The decision may still finish; do not retry automatically.": "Ожидание остановлено. Решение ещё может завершиться; не повторяйте автоматически.",
	"Safety controls unavailable: %s":                                             "Защитные действия недоступны: %s",
	"Could not add this device.":                                                  "Не удалось добавить устройство.",
	"Mass-change decision not confirmed: %s":                                      "Решение массового изменения не подтверждено: %s",
	"Decision ended in state %s; requested decision was not confirmed.":           "Решение завершилось в состоянии %s; запрошенный результат не подтверждён.",
	"Decision outcome is unknown; no retry was sent.":                             "Итог решения неизвестен; повторный запрос не отправлялся.",
	"Exact mass-change set approved on this device.":                              "Точный набор массового изменения разрешён на этом устройстве.",
	"Exact mass-change set declined; it remains blocked until corrected.":         "Точный набор массового изменения отклонён и останется заблокированным до исправления.",
	"original":                "оригинала",
	"snapshot":                "снимка",
	"[hidden]":                "[скрыто]",
	"Pause synchronization":   "Приостановить синхронизацию",
	"Resume synchronization":  "Возобновить синхронизацию",
	"Folder blocked (%s): %s": "Папка заблокирована (%s): %s",
	"Could not change synchronization pause state.":                           "Не удалось изменить состояние синхронизации.",
	"Cached history usage summary; history pages are loaded only on request.": "Кэшированная сводка истории; список загружается только по запросу.",
	"Cancel decision": "Отменить решение",
	"Permanently delete both retained versions of %s (version %s)?":            "Безвозвратно удалить обе сохранённые версии %s (версия %s)?",
	"Creates a new file and never overwrites an existing path. Version %s: %s": "Создаётся новый файл; существующие пути не перезаписываются. Версия %s: %s",
	"Creates a new file and never overwrites an existing path.":                "Создаётся новый файл; существующие пути не перезаписываются.",
	"Version %s: %s": "Версия %s: %s",
	"Exact set: %s · %s · %d deletions, %d replacements of %d files; local to this device.": "Точный набор: %s · %s · удалений — %d, замен — %d из %d файлов; только на этом устройстве.",
	"mass_wait_cancelled": "Ожидание остановлено; решение всё ещё может завершиться.",
}

// PeerStateText — подпись состояния пира для CLI и трея. Код ошибки индекса
// показывается только у повтора без счётчика непринятых файлов: сам текст
// словарный, сообщение демона и прочие данные пира не подставляются.
func PeerStateText(state, errorCode string, failed int) string {
	if state == "retry" && errorCode == "invalid_peer_index" && failed <= 0 {
		return T("invalid peer index; retrying automatically")
	}
	return T(state, failed)
}

// T переводит ключ (английскую строку или код) и подставляет аргументы.
func T(key string, args ...any) string {
	s := key
	if Lang() == "ru" {
		if v, ok := ru[key]; ok {
			s = v
		}
	} else if key == "retry" {
		s = "failed: %d, retrying"
	} else if strings.ToLower(key) == key && !strings.Contains(key, " ") {
		s = strings.ReplaceAll(key, "_", " ") // коды состояний читаемы и так
	}
	if len(args) > 0 && strings.Contains(s, "%") {
		return fmt.Sprintf(s, args...)
	}
	return s
}
