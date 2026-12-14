package app

import (
	"bytes"
	"context"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	maxHistoryPageBytes = 512 << 10
	maxHistoryPageSize  = 50
	maxControlReply     = 1 << 20
	maxControlErrorBody = 64 << 10
	historyRestoreLimit = 2 * time.Minute
	massDecisionLimit   = 10 * time.Second
)

// HistoryStatus is the bounded cached history summary in control status JSON.
func (status *HistoryStatus) UnmarshalJSON(data []byte) error {
	type historyStatusJSON HistoryStatus
	var decoded historyStatusJSON
	if err := decodeControlJSON(data, &decoded, "generation", "versions", "logical_bytes", "limit_bytes", "free_bytes", "reserve_bytes", "blocked", "reason_code", "reason"); err != nil {
		return err
	}
	*status = HistoryStatus(decoded)
	return nil
}

type HistoryStatus struct {
	Generation   uint64 `json:"generation"`
	Versions     int    `json:"versions"`
	LogicalBytes int64  `json:"logical_bytes"`
	LimitBytes   int64  `json:"limit_bytes"`
	FreeBytes    int64  `json:"free_bytes"`
	ReserveBytes int64  `json:"reserve_bytes"`
	Blocked      bool   `json:"blocked"`
	ReasonCode   string `json:"reason_code"`
	Reason       string `json:"reason"`
}

// HistoryEntry is one retained original inode and its optional pre-change snapshot.
func (entry *HistoryEntry) UnmarshalJSON(data []byte) error {
	type historyEntryJSON HistoryEntry
	var decoded historyEntryJSON
	if err := decodeControlJSON(data, &decoded, "id", "name", "event", "created_at", "size", "protected", "has_snapshot", "changed"); err != nil {
		return err
	}
	*entry = HistoryEntry(decoded)
	return nil
}

type HistoryEntry struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Event       string `json:"event"`
	CreatedAt   string `json:"created_at"`
	Size        int64  `json:"size"`
	Protected   bool   `json:"protected"`
	HasSnapshot bool   `json:"has_snapshot"`
	Changed     bool   `json:"changed"`
}

// HistoryListRequest is the bounded query shape accepted by GET /history.
type HistoryListRequest struct {
	Generation uint64 `json:"generation"`
	Limit      int    `json:"limit"`
	Cursor     string `json:"cursor,omitempty"`
	Name       string `json:"name,omitempty"`
}

// HistoryListResponse is the exact JSON shape returned by GET /history.
type HistoryListResponse struct {
	Generation uint64         `json:"generation"`
	Entries    []HistoryEntry `json:"entries"`
	NextCursor string         `json:"next_cursor"`
}

// HistoryRestoreRequest is the exact JSON body accepted by POST /history/restore.
type HistoryRestoreRequest struct {
	Generation uint64 `json:"generation"`
	ID         string `json:"id"`
	Variant    string `json:"variant"`
}

// HistoryRestoreResponse names the new synchronized sibling created by restore.
type HistoryRestoreResponse struct {
	Name string `json:"name"`
}

// HistoryDeleteRequest is the exact JSON body accepted by POST /history/delete.
type HistoryDeleteRequest struct {
	Generation uint64 `json:"generation"`
	ID         string `json:"id"`
	Confirm    bool   `json:"confirm"`
}

// HistoryDeleteResponse is successful only when Deleted is true.
type HistoryDeleteResponse struct {
	Deleted bool `json:"deleted"`
}

// MassChangeDecisionRequest is the exact JSON body accepted by the local decision endpoint.
type MassChangeDecisionRequest struct {
	Direction string `json:"direction"`
	PeerID    string `json:"peer_id,omitempty"`
	Decision  string `json:"decision"`
	Token     string `json:"token"`
}

// MassChangeDecisionAccepted is the HTTP 202 response, never a terminal result.
type MassChangeDecisionAccepted struct {
	RequestID string `json:"request_id"`
	State     string `json:"state"`
}

// MassChangeDecisionStatus is the correlated result returned by the decision poll endpoint.
type MassChangeDecisionStatus struct {
	RequestID string `json:"request_id"`
	State     string `json:"state"`
	ErrorCode string `json:"error_code"`
}

// ControlError retains a typed local-control error code and the legacy response message.
type ControlError struct {
	Code       string
	Message    string
	StatusCode int
}

func (e *ControlError) Error() string {
	if e == nil {
		return "control request failed"
	}
	return e.Message
}

func localControlError(code, message string) error {
	return &ControlError{Code: code, Message: message}
}

func (c *Ctl) doExpected(ctx context.Context, method, requestPath string, in, out any, expectedStatus int, maxReply int64, timeout time.Duration, required ...string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxReply <= 0 {
		maxReply = maxControlReply
	}
	var body io.Reader
	if in != nil {
		encoded, err := json.Marshal(in)
		if err != nil {
			return localControlError("control_invalid_request", "cannot encode control request")
		}
		body = bytes.NewReader(encoded)
	}
	requestCtx := ctx
	cancel := func() {}
	client := c.http
	if timeout > 0 {
		requestCtx, cancel = context.WithTimeout(ctx, timeout)
		copyClient := *c.http
		copyClient.Timeout = 0
		client = &copyClient
	}
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, method, "http://sharedir"+requestPath, body)
	if err != nil {
		return localControlError("control_invalid_request", "cannot construct control request")
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return classifyCtlError(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil {
		return &ControlError{Code: "control_invalid_response", Message: "could not read control response", StatusCode: resp.StatusCode}
	}
	if int64(len(data)) > maxReply {
		return &ControlError{Code: "control_invalid_response", Message: "control response exceeds its size limit", StatusCode: resp.StatusCode}
	}
	if resp.StatusCode != expectedStatus {
		return controlHTTPError(resp.StatusCode, data)
	}
	if out == nil {
		return nil
	}
	if err := decodeControlJSON(data, out, required...); err != nil {
		return &ControlError{Code: "control_invalid_response", Message: "malformed control response", StatusCode: resp.StatusCode}
	}
	return nil
}

func controlHTTPError(status int, data []byte) error {
	var envelope struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if rejectDuplicateJSONKeys(data) == nil && json.Unmarshal(data, &envelope) == nil &&
		envelope.Error != nil && envelope.Error.Code != "" && envelope.Error.Message != "" {
		return &ControlError{Code: envelope.Error.Code, Message: envelope.Error.Message, StatusCode: status}
	}
	code := "control_http_error"
	if status == http.StatusNotFound {
		code = "control_unsupported"
	} else if status == http.StatusAccepted {
		code = "control_unexpected_status"
	}
	message := strings.TrimSpace(string(data))
	if message == "" {
		message = http.StatusText(status)
	}
	return &ControlError{Code: code, Message: message, StatusCode: status}
}

func decodeControlJSON(data []byte, out any, required ...string) error {
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errors.New("response is not a JSON object")
	}
	for _, key := range required {
		if value, ok := fields[key]; !ok || bytes.Equal(value, []byte("null")) {
			return fmt.Errorf("response is missing %q", key)
		}
	}
	return json.Unmarshal(data, out)
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := scanControlJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func scanControlJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("invalid JSON object key")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("duplicate JSON field %q", key)
			}
			seen[key] = struct{}{}
			if err := scanControlJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return errors.New("unterminated JSON object")
		}
	case '[':
		for decoder.More() {
			if err := scanControlJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return errors.New("unterminated JSON array")
		}
	default:
		return errors.New("unexpected JSON delimiter")
	}
	return nil
}

func validHistoryID(id string) bool {
	if len(id) != 32 || strings.ToLower(id) != id {
		return false
	}
	decoded, err := hex.DecodeString(id)
	return err == nil && len(decoded) == 16 && hex.EncodeToString(decoded) == id
}

func validHistoryName(name string) bool {
	return utf8.ValidString(name) && name != "" && name != "." && !path.IsAbs(name) && path.Clean(name) == name &&
		!strings.ContainsAny(name, "\\\x00") && name != ".." && !strings.HasPrefix(name, "../") && norm.NFC.IsNormalString(name)
}

func validHistoryCursor(cursor string) bool {
	if len(cursor) > 2048 {
		return false
	}
	for _, r := range cursor {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("-._~", r)) {
			return false
		}
	}
	return true
}

func validHistoryTimestamp(text string) bool {
	if len(text) != len("2006-01-02T15:04:05Z") && len(text) != len("2006-01-02T15:04:05+00:00") {
		return false
	}
	t, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return false
	}
	_, offset := t.Zone()
	return offset == 0 && t.Nanosecond() == 0
}

func validateHistoryEntry(entry HistoryEntry) error {
	if !validHistoryID(entry.ID) || !validHistoryName(entry.Name) || (entry.Event != "deleted" && entry.Event != "replaced") ||
		!validHistoryTimestamp(entry.CreatedAt) || entry.Size < 0 {
		return errors.New("invalid history entry")
	}
	return nil
}

func validateControlStatus(status *Status) error {
	if status.History != nil {
		history := status.History
		if history.Versions < 0 || history.LogicalBytes < 0 || history.LimitBytes < 0 || history.FreeBytes < 0 ||
			history.ReserveBytes < 0 || len(history.ReasonCode) > 64 || len(history.Reason) > 2048 ||
			!validDiagnosticString(history.ReasonCode) || !utf8.ValidString(history.Reason) {
			return localControlError("control_invalid_response", "invalid history status")
		}
	}
	if status.MassChange != nil {
		mass := status.MassChange
		if (mass.Direction != "inbound" && mass.Direction != "outbound") || !validMassStatusState(mass.State) ||
			mass.DeleteCount < 0 || mass.ReplaceCount < 0 || mass.BaselineFiles < 0 ||
			len(mass.DeleteExamples) > 10 || len(mass.ReplaceExamples) > 10 ||
			len(mass.PeerName) > 256 || len(mass.ReasonCode) > 64 || len(mass.Reason) > 2048 ||
			!utf8.ValidString(mass.PeerName) || !utf8.ValidString(mass.Reason) ||
			!validControlCode(mass.ReasonCode) || mass.Reason == "" {
			return localControlError("control_invalid_response", "invalid mass-change status")
		}
		if (mass.Direction == "inbound" && !validMassPeerID(mass.PeerID)) ||
			(mass.Direction == "outbound" && (mass.PeerID != "" || mass.PeerName != "")) {
			return localControlError("control_invalid_response", "invalid mass-change peer identity")
		}
		for _, examples := range [][]string{mass.DeleteExamples, mass.ReplaceExamples} {
			for _, name := range examples {
				if !validHistoryName(name) {
					return localControlError("control_invalid_response", "invalid mass-change example path")
				}
			}
		}
		if mass.State == "awaiting_decision" && !validMassToken(mass.Token) ||
			mass.State != "awaiting_decision" && mass.Token != "" {
			return localControlError("control_invalid_response", "invalid mass-change token exposure")
		}
	}
	return nil
}

func validDiagnosticString(value string) bool {
	if value == "" {
		return true
	}
	return validControlCode(value)
}

func validControlCode(code string) bool {
	if code == "" || len(code) > 64 {
		return false
	}
	for _, r := range code {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_') {
			return false
		}
	}
	return true
}

func validMassStatusState(state string) bool {
	switch state {
	case "awaiting_decision", "approval_requested", "approved_waiting_root_confirmation", "applying", "declined", "stale", "interrupted_apply", "waiting_for_history":
		return true
	default:
		return false
	}
}

// HistoryList issues GET /history using encoded query parameters and validates the bounded page.
func (c *Ctl) HistoryList(request HistoryListRequest) (*HistoryListResponse, error) {
	if request.Limit < 1 || request.Limit > maxHistoryPageSize || !validHistoryCursor(request.Cursor) ||
		(request.Name != "" && !validHistoryName(request.Name)) {
		return nil, localControlError("history_invalid", "invalid history list query")
	}
	query := url.Values{}
	query.Set("generation", strconv.FormatUint(request.Generation, 10))
	query.Set("limit", strconv.Itoa(request.Limit))
	if request.Cursor != "" {
		query.Set("cursor", request.Cursor)
	}
	if request.Name != "" {
		query.Set("name", request.Name)
	}
	var page HistoryListResponse
	err := c.doExpected(context.Background(), http.MethodGet, "/history?"+query.Encode(), nil, &page, http.StatusOK, maxHistoryPageBytes, 0, "generation", "entries", "next_cursor")
	if err != nil {
		return nil, err
	}
	if page.Generation != request.Generation || page.Entries == nil || len(page.Entries) > request.Limit || !validHistoryCursor(page.NextCursor) {
		return nil, localControlError("control_invalid_response", "invalid history page")
	}
	for _, entry := range page.Entries {
		if err := validateHistoryEntry(entry); err != nil {
			return nil, localControlError("control_invalid_response", "invalid history entry")
		}
	}
	return &page, nil
}

// HistoryRestore sends one non-retried restore request and requires a durable result name.
func (c *Ctl) HistoryRestore(request HistoryRestoreRequest) (*HistoryRestoreResponse, error) {
	if !validHistoryID(request.ID) || (request.Variant != "original" && request.Variant != "snapshot") {
		return nil, localControlError("history_invalid", "invalid history restore request")
	}
	var result HistoryRestoreResponse
	err := c.doExpected(context.Background(), http.MethodPost, "/history/restore", request, &result, http.StatusOK, maxControlErrorBody, historyRestoreLimit, "name")
	if err != nil {
		return nil, err
	}
	if !validHistoryName(result.Name) {
		return nil, localControlError("control_invalid_response", "invalid restored file name")
	}
	return &result, nil
}

// HistoryDelete sends one explicitly confirmed, non-retried destructive request.
func (c *Ctl) HistoryDelete(request HistoryDeleteRequest) (*HistoryDeleteResponse, error) {
	if !validHistoryID(request.ID) || !request.Confirm {
		return nil, localControlError("history_invalid", "history delete requires a canonical ID and confirmation")
	}
	var result HistoryDeleteResponse
	err := c.doExpected(context.Background(), http.MethodPost, "/history/delete", request, &result, http.StatusOK, maxControlErrorBody, 0, "deleted")
	if err != nil {
		return nil, err
	}
	if !result.Deleted {
		return nil, localControlError("control_invalid_response", "history delete was not confirmed by the daemon")
	}
	return &result, nil
}

func validMassPeerID(id string) bool {
	if len(id) != 52 {
		return false
	}
	encoding := base32.StdEncoding.WithPadding(base32.NoPadding)
	decoded, err := encoding.DecodeString(id)
	return err == nil && len(decoded) == 32 && encoding.EncodeToString(decoded) == id
}

func validMassToken(token string) bool {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) || strings.ContainsRune(token, '=') {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	return err == nil && len(decoded) == 32 && base64.RawURLEncoding.EncodeToString(decoded) == token
}

func validMassRequestID(id string) bool {
	if id == "" || id == "." || id == ".." || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("._~-", r)) {
			return false
		}
	}
	return true
}

func validateMassDecisionRequest(request MassChangeDecisionRequest) error {
	if (request.Direction != "outbound" && request.Direction != "inbound") ||
		(request.Decision != "approve" && request.Decision != "decline") || !validMassToken(request.Token) {
		return localControlError("mass_change_invalid", "invalid mass-change decision request")
	}
	if (request.Direction == "inbound" && !validMassPeerID(request.PeerID)) ||
		(request.Direction == "outbound" && request.PeerID != "") {
		return localControlError("mass_change_invalid", "peer identity does not match decision direction")
	}
	return nil
}

// RequestMassChange makes exactly one POST; HTTP 202 is only a revalidation receipt.
func (c *Ctl) RequestMassChange(ctx context.Context, request MassChangeDecisionRequest) (*MassChangeDecisionAccepted, error) {
	if err := validateMassDecisionRequest(request); err != nil {
		return nil, err
	}
	var accepted MassChangeDecisionAccepted
	err := c.doExpected(ctx, http.MethodPost, "/mass-change/decision", request, &accepted, http.StatusAccepted, maxControlErrorBody, massDecisionLimit, "request_id", "state")
	if err != nil {
		return nil, redactControlError(err, request.Token)
	}
	if !validMassRequestID(accepted.RequestID) || accepted.State != "revalidating" {
		return nil, localControlError("control_invalid_response", "invalid mass-change acceptance response")
	}
	return &accepted, nil
}

// MassChangeDecision polls one request ID with the caller's remaining deadline.
func (c *Ctl) MassChangeDecision(ctx context.Context, requestID string, remaining time.Duration) (*MassChangeDecisionStatus, error) {
	if !validMassRequestID(requestID) {
		return nil, localControlError("mass_change_invalid", "invalid mass-change request ID")
	}
	if remaining <= 0 {
		return nil, localControlError("mass_change_pending", "mass-change decision is still pending")
	}
	var result MassChangeDecisionStatus
	requestPath := "/mass-change/decision/" + url.PathEscape(requestID)
	err := c.doExpected(ctx, http.MethodGet, requestPath, nil, &result, http.StatusOK, maxControlErrorBody, remaining, "request_id", "state", "error_code")
	if err != nil {
		return nil, err
	}
	if result.RequestID != requestID || !validMassDecisionResultState(result.State) ||
		(result.ErrorCode != "" && !validControlCode(result.ErrorCode)) {
		return nil, localControlError("control_invalid_response", "mass-change decision response does not match request")
	}
	return &result, nil
}

func validMassDecisionResultState(state string) bool {
	switch state {
	case "approved", "declined", "stale", "blocked", "pending":
		return true
	default:
		return false
	}
}

func redactControlError(err error, secret string) error {
	if err == nil || secret == "" || !strings.Contains(err.Error(), secret) {
		return err
	}
	message := strings.ReplaceAll(err.Error(), secret, "[redacted]")
	var controlErr *ControlError
	if errors.As(err, &controlErr) {
		copyErr := *controlErr
		copyErr.Message = strings.ReplaceAll(copyErr.Message, secret, "[redacted]")
		return &copyErr
	}
	return &redactedClientError{message: message, cause: err}
}

type redactedClientError struct {
	message string
	cause   error
}

func (e *redactedClientError) Error() string { return e.message }
func (e *redactedClientError) Unwrap() error { return e.cause }
