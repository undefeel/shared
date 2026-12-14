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
	"Confirm with: sharedir folder-confirm --action reset|rebind --token %s": "Подтвердите: sharedir folder-confirm --action reset|rebind --token %s",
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
