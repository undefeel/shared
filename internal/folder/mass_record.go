package folder

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	massRecordSchema      uint32 = 1
	massRecordMaxBytes           = 1 << 20
	massRecordMaxExamples        = 10
)

// MassChangeStatus is the bounded user-visible part of a pending mass change.
// Only awaiting_decision carries an actionable token; peer and token fields are
// omitted when empty.
type MassChangeStatus struct {
	Direction       string   `json:"direction"`
	PeerID          string   `json:"peer_id,omitempty"`
	PeerName        string   `json:"peer_name,omitempty"`
	State           string   `json:"state"`
	DeleteCount     int      `json:"delete_count"`
	ReplaceCount    int      `json:"replace_count"`
	BaselineFiles   int      `json:"baseline_files"`
	DeleteExamples  []string `json:"delete_examples"`
	ReplaceExamples []string `json:"replace_examples"`
	Token           string   `json:"token,omitempty"`
	ReasonCode      string   `json:"reason_code"`
	Reason          string   `json:"reason"`
}

// massRecord is the bounded, versioned sidecar record. The selected digest and
// request metadata bind a decision to one candidate without storing file data.
type massRecord struct {
	Schema              uint32           `json:"schema"`
	Status              MassChangeStatus `json:"status"`
	Source              string           `json:"source"`
	StoreID             [16]byte         `json:"store_id"`
	Binding             rootBinding      `json:"binding"`
	ConfirmedGeneration uint64           `json:"confirmed_generation"`
	BaselineGeneration  uint64           `json:"baseline_generation"`
	BaselineDigest      [32]byte         `json:"baseline_digest"`
	CandidateDigest     [32]byte         `json:"candidate_digest"`
	SelectedDigest      [32]byte         `json:"selected_digest"`
	RemoteEpoch         string           `json:"remote_epoch"`
	RemoteCursor        uint64           `json:"remote_cursor"`
	RequestID           string           `json:"request_id"`
	Decision            string           `json:"decision"`
	Result              string           `json:"result"`
}

func (f *Folder) massRecordPath() string {
	return filepath.Join(filepath.Dir(f.statePath), "mass-change.json")
}

// newMassToken creates a single-use token with 256 bits of randomness.
func newMassToken() (string, error) {
	var raw [32]byte
	if _, err := io.ReadFull(rand.Reader, raw[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// readMassRecord returns nil,nil only when the sidecar is genuinely absent.
// Callers must validate the record's current root/store/candidate binding before
// using it. It acquires no Folder locks and changes no in-memory state.
func (f *Folder) readMassRecord() (*massRecord, error) {
	if f == nil || f.statePath == "" {
		return nil, errors.New("mass-change state path is empty")
	}
	path := f.massRecordPath()
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("stat mass-change record: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("mass-change record is not a regular file")
	}

	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("open mass-change record: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat opened mass-change record: %w", err)
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return nil, errors.New("mass-change record changed or is not a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, massRecordMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read mass-change record: %w", err)
	}
	if len(data) > massRecordMaxBytes {
		return nil, fmt.Errorf("mass-change record exceeds %d bytes", massRecordMaxBytes)
	}
	record, err := decodeMassRecord(data)
	if err != nil {
		return nil, fmt.Errorf("decode mass-change record: %w", err)
	}
	if err := record.validate(); err != nil {
		return nil, fmt.Errorf("validate mass-change record: %w", err)
	}
	return record, nil
}

// writeMassRecord durably replaces or clears the sidecar. A post-rename sync
// error is ambiguous: the caller must read and reconcile the record, then
// validate its current binding, before continuing. This helper takes no locks.
func (f *Folder) writeMassRecord(record *massRecord) error {
	if f == nil || f.statePath == "" {
		return errors.New("mass-change state path is empty")
	}
	if record != nil {
		if err := record.validate(); err != nil {
			return fmt.Errorf("invalid mass-change record: %w", err)
		}
	}
	// Never replace or clear evidence that is corrupt, a symlink, or otherwise
	// unreadable. In particular, ambiguity after a prior rename requires caller
	// reconciliation instead of blindly overwriting the durable state.
	if _, err := f.readMassRecord(); err != nil {
		return fmt.Errorf("existing mass-change record is invalid: %w", err)
	}
	path := f.massRecordPath()
	if record == nil {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove mass-change record: %w", err)
		}
		if err := f.syncMassRecordDir(); err != nil {
			return fmt.Errorf("mass-change clear durability is uncertain: %w", err)
		}
		return nil
	}

	marshal := f.persistHooks.marshal
	if marshal == nil {
		marshal = json.Marshal
	}
	data, err := marshal(record)
	if err != nil {
		return fmt.Errorf("marshal mass-change record: %w", err)
	}
	if len(data) == 0 || len(data) > massRecordMaxBytes {
		return fmt.Errorf("mass-change record size %d is outside limit", len(data))
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".sharedir-mass-change-")
	if err != nil {
		return fmt.Errorf("create mass-change temporary file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return fmt.Errorf("set mass-change temporary permissions: %w", err)
	}
	if err := f.writeMassRecordData(tmpName, tmp, data); err != nil {
		return fmt.Errorf("write mass-change temporary file: %w", err)
	}
	flush := f.persistHooks.syncFile
	if flush == nil {
		flush = func(file *os.File) error { return f.persistHooks.durableFile(file, "mass-change") }
	}
	if err := flush(tmp); err != nil {
		return fmt.Errorf("flush mass-change temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close mass-change temporary file: %w", err)
	}
	rename := f.persistHooks.rename
	if rename == nil {
		rename = os.Rename
	}
	if err := rename(tmpName, path); err != nil {
		return fmt.Errorf("replace mass-change record: %w", err)
	}
	if err := f.syncMassRecordDir(); err != nil {
		return fmt.Errorf("mass-change rename completed but directory durability is uncertain: %w", err)
	}
	return nil
}

func (f *Folder) writeMassRecordData(path string, dst io.Writer, data []byte) error {
	n, err := f.persistHooks.write("mass-change", path, dst, data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func (f *Folder) syncMassRecordDir() error {
	dir, err := os.Open(filepath.Dir(f.massRecordPath()))
	if err != nil {
		return err
	}
	defer dir.Close()
	if f.persistHooks.syncDir != nil {
		return f.persistHooks.syncDir(dir)
	}
	return f.persistHooks.fsyncOnly(dir, "mass-change-dir")
}

func decodeMassRecord(data []byte) (*massRecord, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("record is not valid UTF-8")
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("record must be a JSON object")
	}
	if err := requireJSONFields(fields,
		"schema", "status", "source", "store_id", "binding", "confirmed_generation", "baseline_generation",
		"baseline_digest", "candidate_digest", "selected_digest", "remote_epoch", "remote_cursor", "request_id", "decision", "result"); err != nil {
		return nil, err
	}
	if err := validateJSONByteArray(fields["store_id"], 16); err != nil {
		return nil, fmt.Errorf("store_id: %w", err)
	}
	for _, key := range []string{"baseline_digest", "candidate_digest", "selected_digest"} {
		if err := validateJSONByteArray(fields[key], sha256.Size); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
	}
	var statusFields map[string]json.RawMessage
	if err := json.Unmarshal(fields["status"], &statusFields); err != nil {
		return nil, fmt.Errorf("status: %w", err)
	}
	if err := requireJSONFields(statusFields, "direction", "state", "delete_count", "replace_count", "baseline_files", "delete_examples", "replace_examples", "reason_code", "reason"); err != nil {
		return nil, fmt.Errorf("status: %w", err)
	}
	var bindingFields map[string]json.RawMessage
	if err := json.Unmarshal(fields["binding"], &bindingFields); err != nil {
		return nil, fmt.Errorf("binding: %w", err)
	}
	if err := requireJSONFields(bindingFields, "path", "device", "inode"); err != nil {
		return nil, fmt.Errorf("binding: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var record massRecord
	if err := dec.Decode(&record); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("record has trailing JSON data")
		}
		return nil, fmt.Errorf("trailing record data: %w", err)
	}
	return &record, nil
}

func requireJSONFields(fields map[string]json.RawMessage, required ...string) error {
	if fields == nil {
		return errors.New("expected JSON object")
	}
	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("missing required field %q", key)
		}
	}
	return nil
}

func validateJSONByteArray(raw json.RawMessage, want int) error {
	var values []json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil {
		return err
	}
	if len(values) != want {
		return fmt.Errorf("expected %d bytes, got %d", want, len(values))
	}
	for i, value := range values {
		trimmed := bytes.TrimSpace(value)
		if len(trimmed) == 0 || trimmed[0] < '0' || trimmed[0] > '9' {
			return fmt.Errorf("byte %d is not an unsigned integer", i)
		}
		var b uint8
		if err := json.Unmarshal(value, &b); err != nil {
			return fmt.Errorf("byte %d: %w", i, err)
		}
	}
	return nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := scanJSONValue(dec); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("record has trailing JSON data")
		}
		return fmt.Errorf("trailing record data: %w", err)
	}
	return nil
}

func scanJSONValue(dec *json.Decoder) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	delim, isDelim := token.(json.Delim)
	if !isDelim {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("invalid object key")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate JSON field %q", key)
			}
			seen[key] = struct{}{}
			if err := scanJSONValue(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return errors.New("unterminated JSON object")
		}
	case '[':
		for dec.More() {
			if err := scanJSONValue(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return errors.New("unterminated JSON array")
		}
	default:
		return errors.New("unexpected JSON delimiter")
	}
	return nil
}

func (r *massRecord) validate() error {
	if r == nil {
		return errors.New("nil mass-change record")
	}
	if r.Schema != massRecordSchema {
		return fmt.Errorf("unsupported mass-change schema %d", r.Schema)
	}
	if r.StoreID == ([16]byte{}) {
		return errors.New("mass-change store ID is empty")
	}
	if !validMassBinding(r.Binding) {
		return errors.New("invalid mass-change root binding")
	}
	if r.BaselineDigest == ([32]byte{}) || r.CandidateDigest == ([32]byte{}) || r.SelectedDigest == ([32]byte{}) {
		return errors.New("mass-change digest evidence is incomplete")
	}
	if r.Source != "scan" && r.Source != "peer" && r.Source != "root_rebind" && r.Source != "interrupted_apply" {
		return errors.New("invalid mass-change source")
	}
	s := &r.Status
	if s.Direction != "outbound" && s.Direction != "inbound" {
		return errors.New("invalid mass-change direction")
	}
	if !validMassState(s.State) {
		return errors.New("invalid mass-change state")
	}
	if s.BaselineFiles < 0 || s.DeleteCount < 0 || s.ReplaceCount < 0 || s.DeleteCount > s.BaselineFiles || s.ReplaceCount > s.BaselineFiles || s.DeleteCount > s.BaselineFiles-s.ReplaceCount {
		return errors.New("impossible mass-change counts")
	}
	if len(s.DeleteExamples) > massRecordMaxExamples || len(s.ReplaceExamples) > massRecordMaxExamples || s.DeleteExamples == nil || s.ReplaceExamples == nil {
		return errors.New("invalid mass-change example list")
	}
	if len(s.DeleteExamples) > s.DeleteCount || len(s.ReplaceExamples) > s.ReplaceCount {
		return errors.New("mass-change examples exceed counts")
	}
	if !validMassExamples(s.DeleteExamples) || !validMassExamples(s.ReplaceExamples) {
		return errors.New("mass-change examples are not sorted canonical paths")
	}
	for _, deleted := range s.DeleteExamples {
		if containsSorted(s.ReplaceExamples, deleted) {
			return errors.New("mass-change example appears in both categories")
		}
	}
	if s.Direction == "inbound" {
		if !validMassPeerID(s.PeerID) || !validMassText(s.PeerName, 255, true) || !validMassEpoch(r.RemoteEpoch) {
			return errors.New("invalid inbound peer evidence")
		}
	} else if s.PeerID != "" || s.PeerName != "" || r.RemoteEpoch != "" || r.RemoteCursor != 0 {
		return errors.New("outbound record contains remote peer evidence")
	}
	if (r.Source == "scan" || r.Source == "root_rebind") && s.Direction != "outbound" || (r.Source == "peer" || r.Source == "interrupted_apply") && s.Direction != "inbound" {
		return errors.New("mass-change source and direction disagree")
	}
	if r.Source == "root_rebind" && s.State == "applying" || s.State == "approved_waiting_root_confirmation" && (r.Source != "root_rebind" || s.Direction != "outbound" || r.Decision != "approve") {
		return errors.New("invalid root-rebind decision evidence")
	}
	if s.State == "interrupted_apply" && (r.Source != "interrupted_apply" || s.Direction != "inbound" || r.Decision != "approve") {
		return errors.New("invalid interrupted-apply evidence")
	}
	if s.State == "applying" && (s.Direction != "inbound" || r.Decision != "approve") {
		return errors.New("invalid applying decision evidence")
	}
	if s.Token != "" && (s.State != "awaiting_decision" || !validMassToken(s.Token)) {
		return errors.New("actionable token is exposed outside awaiting_decision")
	}
	if s.State == "awaiting_decision" {
		if !validMassToken(s.Token) || r.RequestID != "" || r.Decision != "" || r.Result != "" {
			return errors.New("awaiting_decision requires only a fresh token")
		}
	} else if s.Token != "" {
		return errors.New("non-actionable mass-change state exposes a token")
	}
	if r.RequestID != "" && !validMassRequestID(r.RequestID) {
		return errors.New("invalid mass-change request ID")
	}
	if r.Decision != "" && r.Decision != "approve" && r.Decision != "decline" {
		return errors.New("invalid mass-change decision")
	}
	if s.State == "approval_requested" && (r.RequestID == "" || r.Decision == "") {
		return errors.New("approval_requested requires separate decision request identity")
	}
	if s.State == "declined" && r.Decision != "decline" {
		return errors.New("declined state requires a decline decision")
	}
	if !validMassCode(s.ReasonCode, 64) || !validMassText(s.Reason, 2048, false) {
		return errors.New("invalid mass-change reason")
	}
	if r.Result != "" && !validMassCode(r.Result, 128) {
		return errors.New("invalid mass-change result")
	}
	return nil
}

func validMassBinding(binding rootBinding) bool {
	return binding.Path != "" && utf8.ValidString(binding.Path) && filepath.IsAbs(binding.Path) && filepath.Clean(binding.Path) == binding.Path && !strings.ContainsRune(binding.Path, '\x00') && binding.Device != 0 && binding.Inode != 0
}

func validMassState(state string) bool {
	switch state {
	case "awaiting_decision", "approval_requested", "approved_waiting_root_confirmation", "applying", "declined", "stale", "interrupted_apply", "waiting_for_history":
		return true
	default:
		return false
	}
}

func validMassToken(token string) bool {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) || strings.ContainsRune(token, '=') {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	return err == nil && len(decoded) == 32 && base64.RawURLEncoding.EncodeToString(decoded) == token
}

func validMassPeerID(id string) bool {
	if len(id) != 52 {
		return false
	}
	encoding := base32.StdEncoding.WithPadding(base32.NoPadding)
	decoded, err := encoding.DecodeString(id)
	return err == nil && len(decoded) == sha256.Size && encoding.EncodeToString(decoded) == id
}

func validMassEpoch(epoch string) bool {
	if len(epoch) != 32 {
		return false
	}
	for _, c := range epoch {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func validMassRequestID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("._~-", c)) {
			return false
		}
	}
	return true
}

func validMassCode(code string, max int) bool {
	if len(code) == 0 || len(code) > max {
		return false
	}
	for _, c := range code {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

func validMassText(text string, max int, emptyOK bool) bool {
	if len(text) > max || (!emptyOK && text == "") || !utf8.ValidString(text) {
		return false
	}
	for _, r := range text {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validMassExamples(paths []string) bool {
	for i, name := range paths {
		if !validName(name) || i > 0 && paths[i-1] >= name {
			return false
		}
	}
	return true
}

func containsSorted(paths []string, name string) bool {
	i := sort.SearchStrings(paths, name)
	return i < len(paths) && paths[i] == name
}
