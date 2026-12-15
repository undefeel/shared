package app

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"sharedir/internal/folder"
)

const (
	maxHistoryControlBody      = 4 << 10
	maxHistoryControlCursor    = 256
	maxHistoryControlNameBytes = 4096
)

// registerHistoryControlRoutes adds history only to the local control socket.
func registerHistoryControlRoutes(mux *http.ServeMux, d *Daemon) {
	mux.HandleFunc("/history", d.handleHistoryList)
	mux.HandleFunc("/history/restore", d.handleHistoryRestore)
	mux.HandleFunc("/history/delete", d.handleHistoryDelete)
}

func (d *Daemon) handleHistoryList(w http.ResponseWriter, r *http.Request) {
	if !historyControlPath(r, "/history") {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if r.Method != http.MethodGet {
		writeHistoryControlError(w, http.StatusMethodNotAllowed, folder.HistoryInvalid)
		return
	}
	generation, limit, cursor, name, err := parseHistoryListQuery(r)
	if err != nil {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if d == nil || d.folder == nil {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
		return
	}
	page, err := d.folder.ListHistory(r.Context(), generation, name, cursor, limit)
	if err != nil {
		writeHistoryOperationError(w, err)
		return
	}
	if !writeHistoryControlJSON(w, http.StatusOK, page, maxHistoryPageBytes) {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
	}
}

func (d *Daemon) handleHistoryRestore(w http.ResponseWriter, r *http.Request) {
	if !historyControlPath(r, "/history/restore") || r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if r.Method != http.MethodPost {
		writeHistoryControlError(w, http.StatusMethodNotAllowed, folder.HistoryInvalid)
		return
	}
	var request HistoryRestoreRequest
	if !decodeHistoryControlBody(w, r, &request,
		[]string{"generation", "id", "variant"}, []string{"generation", "id", "variant"}) {
		return
	}
	if !validHistoryID(request.ID) || (request.Variant != "original" && request.Variant != "snapshot") {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if d == nil || d.folder == nil {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
		return
	}
	f := d.folder
	before := f.HistoryStatus()
	name, err := f.RestoreHistory(r.Context(), request.Generation, request.ID, request.Variant)
	// The rename already enters the existing folder watcher; notify status observers
	// even when durability is uncertain without starting a duplicate scan.
	d.notifyHistoryControlChange(f, before, name != "")
	if err != nil {
		writeHistoryOperationError(w, err)
		return
	}
	if name == "" {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
		return
	}
	if !writeHistoryControlJSON(w, http.StatusOK, HistoryRestoreResponse{Name: name}, maxHistoryControlBody) {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
	}
}

func (d *Daemon) handleHistoryDelete(w http.ResponseWriter, r *http.Request) {
	if !historyControlPath(r, "/history/delete") || r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if r.Method != http.MethodPost {
		writeHistoryControlError(w, http.StatusMethodNotAllowed, folder.HistoryInvalid)
		return
	}
	var request HistoryDeleteRequest
	if !decodeHistoryControlBody(w, r, &request,
		[]string{"generation", "id", "confirm"}, []string{"generation", "id", "confirm"}) {
		return
	}
	if !validHistoryID(request.ID) || !request.Confirm {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return
	}
	if d == nil || d.folder == nil {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
		return
	}
	f := d.folder
	before := f.HistoryStatus()
	err := f.DeleteHistory(r.Context(), request.Generation, request.ID, request.Confirm)
	d.notifyHistoryControlChange(f, before, false)
	if err != nil {
		writeHistoryOperationError(w, err)
		return
	}
	if !writeHistoryControlJSON(w, http.StatusOK, HistoryDeleteResponse{Deleted: true}, maxHistoryControlBody) {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
	}
}

func historyControlPath(r *http.Request, expected string) bool {
	return r != nil && r.URL != nil && r.URL.Path == expected && r.URL.EscapedPath() == expected
}

func parseHistoryListQuery(r *http.Request) (uint64, int, string, string, error) {
	if r == nil || r.URL == nil {
		return 0, 0, "", "", errors.New("missing history URL")
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, 0, "", "", err
	}
	allowed := map[string]struct{}{
		"generation": {}, "limit": {}, "cursor": {}, "name": {},
	}
	for key, entries := range values {
		if _, ok := allowed[key]; !ok || len(entries) != 1 {
			return 0, 0, "", "", errors.New("unexpected or repeated history query field")
		}
	}
	generationText, ok := singleHistoryQueryValue(values, "generation")
	if !ok {
		return 0, 0, "", "", errors.New("history generation is required")
	}
	generation, ok := parseHistoryDecimal(generationText, 64)
	if !ok {
		return 0, 0, "", "", errors.New("history generation is invalid")
	}

	limit := maxHistoryPageSize
	if limitText, present := singleHistoryQueryValue(values, "limit"); present {
		parsed, valid := parseHistoryDecimal(limitText, 8)
		if !valid || parsed < 1 || parsed > maxHistoryPageSize {
			return 0, 0, "", "", errors.New("history limit is invalid")
		}
		limit = int(parsed)
	}

	cursor := ""
	if value, present := singleHistoryQueryValue(values, "cursor"); present {
		if value == "" || len(value) > maxHistoryControlCursor || !validHistoryControlCursor(value) {
			return 0, 0, "", "", errors.New("history cursor is invalid")
		}
		cursor = value
	}

	name := ""
	if value, present := singleHistoryQueryValue(values, "name"); present {
		if len(value) > maxHistoryControlNameBytes || !validHistoryName(value) {
			return 0, 0, "", "", errors.New("history name is not canonical")
		}
		name = value
	}
	return generation, limit, cursor, name, nil
}

func singleHistoryQueryValue(values url.Values, key string) (string, bool) {
	entries, ok := values[key]
	if !ok || len(entries) != 1 {
		return "", false
	}
	return entries[0], true
}

func parseHistoryDecimal(value string, bitSize int) (uint64, bool) {
	if value == "" {
		return 0, false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	parsed, err := strconv.ParseUint(value, 10, bitSize)
	return parsed, err == nil
}

func validHistoryControlCursor(cursor string) bool {
	for _, r := range cursor {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || strings.ContainsRune("-._~", r)) {
			return false
		}
	}
	return true
}

func decodeHistoryControlBody(w http.ResponseWriter, r *http.Request, out any, allowed, required []string) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHistoryControlBody))
	if err != nil {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return false
	}
	if err := decodeStrictControlObject(data, out, allowed, required); err != nil {
		writeHistoryControlError(w, http.StatusBadRequest, folder.HistoryInvalid)
		return false
	}
	return true
}

func safeHistoryStatusReason(status folder.HistoryStatus) string {
	if !status.Blocked {
		return ""
	}
	switch status.ReasonCode {
	case "history_capacity":
		return "The logical history capacity is exhausted."
	case "history_path_limit":
		return "A path has reached its retained-version limit."
	case "history_free_floor":
		return "Free space is below the history reserve."
	case "history_collision":
		return "History storage ownership could not be verified."
	default:
		return "History inventory or durability is unavailable."
	}
}

func (d *Daemon) notifyHistoryControlChange(f *folder.Folder, before folder.HistoryStatus, visible bool) {
	if f == nil {
		return
	}
	after := f.HistoryStatus()
	if visible || before != after {
		// Folder methods release their locks before observers run; no daemon
		// mutex is held while reading or publishing folder state.
		if d != nil {
			d.changed()
		}
	}
}

func writeHistoryOperationError(w http.ResponseWriter, err error) {
	var historyErr *folder.HistoryOperationError
	if !errors.As(err, &historyErr) {
		writeHistoryControlError(w, http.StatusServiceUnavailable, folder.HistoryUnavailable)
		return
	}
	writeHistoryControlError(w, historyControlStatus(historyErr.Code), historyErr.Code)
}

func historyControlStatus(code folder.HistoryErrorCode) int {
	switch code {
	case folder.HistoryInvalid:
		return http.StatusBadRequest
	case folder.HistoryStale:
		return http.StatusConflict
	case folder.HistoryCapacity:
		return http.StatusInsufficientStorage
	default:
		return http.StatusServiceUnavailable
	}
}

func writeHistoryControlError(w http.ResponseWriter, status int, code folder.HistoryErrorCode) {
	message := "History operation is unavailable or durability could not be confirmed."
	switch code {
	case folder.HistoryInvalid:
		message = "Invalid history request."
	case folder.HistoryStale:
		message = "History generation or entry is stale."
	case folder.HistoryCapacity:
		message = "History capacity is unavailable."
	default:
		code = folder.HistoryUnavailable
	}
	writeHistoryControlJSON(w, status, struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}{Error: struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}{Code: string(code), Message: message}}, maxHistoryControlBody)
}

func writeHistoryControlJSON(w http.ResponseWriter, status int, value any, limit int) bool {
	data, err := json.Marshal(value)
	if err != nil || len(data) > limit {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
	return true
}
