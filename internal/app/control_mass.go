package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"sharedir/internal/folder"
)

const maxMassDecisionBody = 4 << 10

// registerMassChangeControlRoutes installs only local control-socket routes.
// RequestMassChangeDecision owns the coalescing wake; these handlers never
// consume it or run producer revalidation themselves.
func registerMassChangeControlRoutes(mux *http.ServeMux, d *Daemon) {
	mux.HandleFunc("/mass-change/decision", d.handleMassChangeDecision)
	mux.HandleFunc("/mass-change/decision/", d.handleMassChangeDecision)
}

func (d *Daemon) handleMassChangeDecision(w http.ResponseWriter, r *http.Request) {
	if r.URL == nil || r.URL.EscapedPath() != r.URL.Path {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}

	switch {
	case r.URL.Path == "/mass-change/decision":
		if r.Method != http.MethodPost {
			writeMassControlError(w, http.StatusMethodNotAllowed, folder.MassChangeCodeInvalid)
			return
		}
		d.handleMassChangeDecisionPost(w, r)
	case strings.HasPrefix(r.URL.Path, "/mass-change/decision/"):
		if r.Method != http.MethodGet {
			writeMassControlError(w, http.StatusMethodNotAllowed, folder.MassChangeCodeInvalid)
			return
		}
		requestID := strings.TrimPrefix(r.URL.Path, "/mass-change/decision/")
		if requestID == "" || strings.ContainsRune(requestID, '/') || !validMassRequestID(requestID) {
			writeMassControlError(w, http.StatusNotFound, "control_not_found")
			return
		}
		d.handleMassChangeDecisionGet(w, requestID)
	default:
		writeMassControlError(w, http.StatusNotFound, "control_not_found")
	}
}

func (d *Daemon) handleMassChangeDecisionPost(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxMassDecisionBody))
	if err != nil {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}
	var request MassChangeDecisionRequest
	if err := decodeStrictControlObject(data, &request,
		[]string{"direction", "peer_id", "decision", "token"},
		[]string{"direction", "decision", "token"}); err != nil {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}
	if err := validateMassDecisionRequest(request); err != nil {
		writeMassControlError(w, http.StatusBadRequest, folder.MassChangeCodeInvalid)
		return
	}
	f := d.massChangeFolder()
	if f == nil {
		writeMassControlError(w, http.StatusServiceUnavailable, folder.MassChangeCodePersistence)
		return
	}
	accepted, err := f.RequestMassChangeDecision(
		folder.MassChangeDirection(request.Direction), request.PeerID, request.Token,
		folder.MassChangeDecision(request.Decision),
	)
	if err != nil {
		writeMassControlFailure(w, err)
		return
	}
	if !validMassRequestID(accepted.RequestID) || accepted.State != "revalidating" {
		writeMassControlError(w, http.StatusServiceUnavailable, folder.MassChangeCodePersistence)
		return
	}
	d.changed()
	writeMassControlJSON(w, http.StatusAccepted, MassChangeDecisionAccepted{
		RequestID: accepted.RequestID,
		State:     accepted.State,
	})
}

func (d *Daemon) handleMassChangeDecisionGet(w http.ResponseWriter, requestID string) {
	f := d.massChangeFolder()
	if f == nil {
		writeMassControlError(w, http.StatusServiceUnavailable, folder.MassChangeCodePersistence)
		return
	}
	result, err := f.MassChangeDecisionResult(requestID)
	if err != nil {
		var massErr *folder.MassChangeError
		if errors.As(err, &massErr) && massErr.Code == folder.MassChangeCodeStale {
			writeMassControlError(w, http.StatusNotFound, folder.MassChangeCodeStale)
			return
		}
		writeMassControlFailure(w, err)
		return
	}
	if result.RequestID != requestID || !validMassDecisionResultState(result.State) ||
		(result.ErrorCode != "" && !validControlCode(result.ErrorCode)) {
		writeMassControlError(w, http.StatusServiceUnavailable, folder.MassChangeCodePersistence)
		return
	}
	writeMassControlJSON(w, http.StatusOK, MassChangeDecisionStatus{
		RequestID: result.RequestID,
		State:     result.State,
		ErrorCode: result.ErrorCode,
	})
}

func (d *Daemon) massChangeFolder() *folder.Folder {
	if d == nil {
		return nil
	}
	return d.folder
}

func massChangeStatusBlocksSync(state string) bool {
	switch state {
	case "awaiting_decision", "approval_requested", "approved_waiting_root_confirmation",
		"applying", "declined", "stale", "interrupted_apply", "waiting_for_history":
		return true
	default:
		return false
	}
}

// decodeStrictControlObject is shared by local control request parsers. It
// requires one JSON object, rejects duplicate or unknown keys and null values,
// and leaves field-specific validation to the typed caller.
func decodeStrictControlObject(data []byte, out any, allowed, required []string) error {
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errors.New("expected one JSON object")
	}
	allowedSet := make(map[string]struct{}, len(allowed))
	for _, key := range allowed {
		allowedSet[key] = struct{}{}
	}
	for key, value := range fields {
		if _, ok := allowedSet[key]; !ok {
			return errors.New("unknown JSON field")
		}
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return errors.New("null JSON fields are not accepted")
		}
	}
	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return errors.New("required JSON field is missing")
		}
	}
	return json.Unmarshal(data, out)
}

func writeMassControlFailure(w http.ResponseWriter, err error) {
	code := folder.MassChangeCodePersistence
	var massErr *folder.MassChangeError
	if errors.As(err, &massErr) {
		code = massErr.Code
	} else {
		var controlErr *ControlError
		if errors.As(err, &controlErr) && controlErr.Code == folder.MassChangeCodeInvalid {
			code = controlErr.Code
		}
	}
	writeMassControlError(w, massChangeHTTPStatus(code), code)
}

func massChangeHTTPStatus(code string) int {
	switch code {
	case folder.MassChangeCodeInvalid:
		return http.StatusBadRequest
	case folder.MassChangeCodeStale, folder.MassChangeCodeConflict,
		folder.MassChangeCodeDeclined, folder.MassChangeCodeBusy:
		return http.StatusConflict
	case folder.MassChangeCodeRootBlocked:
		return http.StatusLocked
	case folder.MassChangeCodePeerUnavailable, folder.MassChangeCodePersistence:
		return http.StatusServiceUnavailable
	case folder.MassChangeCodePending:
		return http.StatusAccepted
	default:
		return http.StatusServiceUnavailable
	}
}

func writeMassControlError(w http.ResponseWriter, status int, code string) {
	message := massControlErrorMessage(code)
	if message == "" {
		code = folder.MassChangeCodePersistence
		message = massControlErrorMessage(code)
	}
	writeMassControlJSON(w, status, massControlErrorEnvelope{
		Error: massControlError{Code: code, Message: message},
	})
}

type massControlErrorEnvelope struct {
	Error massControlError `json:"error"`
}

type massControlError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func massControlErrorMessage(code string) string {
	switch code {
	case folder.MassChangeCodeInvalid:
		return "Invalid mass-change decision request."
	case folder.MassChangeCodeStale:
		return "Decision request is stale or unknown."
	case folder.MassChangeCodeConflict:
		return "A different decision was already requested for this token."
	case folder.MassChangeCodeDeclined:
		return "This exact candidate was declined and remains blocked."
	case folder.MassChangeCodeBusy:
		return "Another mass-change candidate is active."
	case folder.MassChangeCodeRootBlocked:
		return "The folder root remains blocked."
	case folder.MassChangeCodePeerUnavailable:
		return "The peer is unavailable for revalidation."
	case folder.MassChangeCodePersistence:
		return "Mass-change persistence is unavailable or uncertain."
	case folder.MassChangeCodePending:
		return "Mass-change decision is still pending."
	case "control_not_found":
		return "Mass-change control route was not found."
	default:
		return ""
	}
}

func writeMassControlJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
