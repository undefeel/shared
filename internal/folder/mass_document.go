package folder

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	massDocumentSchema    uint32 = 2
	massDocumentMaxFences        = 4096
)

// ErrMassDocumentCapacity identifies a document that cannot be represented
// within the approved fence-count or encoded-byte limits. Callers must fail
// closed without discarding existing evidence.
var ErrMassDocumentCapacity = errors.New("mass-change document capacity exceeded")

// massDocument is the complete private persistence unit. MembershipEpoch is
// mandatory exactly when Active is present; zero is a valid initial epoch.
type massDocument struct {
	Schema          uint32      `json:"schema"`
	Active          *massRecord `json:"active,omitempty"`
	MembershipEpoch *uint64     `json:"membership_epoch,omitempty"`
	RemovalIntent   string      `json:"removal_intent,omitempty"`
	Fences          []string    `json:"fences"`
}

func emptyMassDocument() *massDocument {
	return &massDocument{Schema: massDocumentSchema, Fences: []string{}}
}

func cloneMassDocument(doc *massDocument) *massDocument {
	if doc == nil {
		return nil
	}
	cloned := *doc
	if doc.Active != nil {
		cloned.Active = cloneMassRecord(doc.Active)
	}
	if doc.MembershipEpoch != nil {
		epoch := *doc.MembershipEpoch
		cloned.MembershipEpoch = &epoch
	}
	cloned.Fences = append([]string{}, doc.Fences...)
	return &cloned
}

func (doc *massDocument) validate() error {
	if doc == nil || doc.Schema != massDocumentSchema {
		if doc == nil {
			return errors.New("nil mass-change document")
		}
		return fmt.Errorf("unsupported mass-change document schema %d", doc.Schema)
	}
	if doc.Fences == nil {
		return errors.New("mass-change fences must be an array")
	}
	if len(doc.Fences) > massDocumentMaxFences {
		return fmt.Errorf("%w: %d fences exceeds %d", ErrMassDocumentCapacity, len(doc.Fences), massDocumentMaxFences)
	}
	for i, id := range doc.Fences {
		if !validMassPeerID(id) {
			return fmt.Errorf("invalid dormant mass-change peer ID at index %d", i)
		}
		if i > 0 && doc.Fences[i-1] >= id {
			return errors.New("dormant mass-change peer IDs are not sorted and unique")
		}
	}
	if doc.RemovalIntent != "" && !validMassPeerID(doc.RemovalIntent) {
		return errors.New("invalid mass-change removal intent peer ID")
	}
	if doc.Active == nil {
		if doc.MembershipEpoch != nil {
			return errors.New("membership epoch without active mass-change record")
		}
	} else {
		if doc.MembershipEpoch == nil {
			return errors.New("active mass-change record requires membership epoch")
		}
		if err := doc.Active.validate(); err != nil {
			return fmt.Errorf("invalid active mass-change record: %w", err)
		}
	}
	return nil
}

// readMassDocument returns nil,nil,false only when the sidecar is absent. It
// takes no Folder locks and never rewrites a legacy record. Callers that mutate
// the document must serialize with saveMu (and follow scanMu → saveMu when
// participating in gate transitions).
func (f *Folder) readMassDocument() (*massDocument, bool, error) {
	if f == nil || f.statePath == "" {
		return nil, false, errors.New("mass-change state path is empty")
	}
	path := f.massRecordPath()
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("stat mass-change document: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, false, errors.New("mass-change document is not a regular file")
	}
	if info.Size() > massRecordMaxBytes {
		return nil, false, fmt.Errorf("%w: encoded document exceeds %d bytes", ErrMassDocumentCapacity, massRecordMaxBytes)
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, false, fmt.Errorf("open mass-change document: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("stat opened mass-change document: %w", err)
	}
	if !opened.Mode().IsRegular() || !sameMassDocumentSnapshot(info, opened) {
		return nil, false, errors.New("mass-change document changed or is not a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, massRecordMaxBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("read mass-change document: %w", err)
	}
	if len(data) > massRecordMaxBytes {
		return nil, false, fmt.Errorf("%w: encoded document exceeds %d bytes", ErrMassDocumentCapacity, massRecordMaxBytes)
	}
	afterRead, err := file.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("restat mass-change document: %w", err)
	}
	if !sameMassDocumentSnapshot(opened, afterRead) {
		return nil, false, errors.New("mass-change document changed while being read")
	}
	doc, legacy, err := decodeMassDocument(data)
	if err != nil {
		return nil, false, fmt.Errorf("decode mass-change document: %w", err)
	}
	if legacy {
		if err := doc.Active.validate(); err != nil {
			return nil, false, fmt.Errorf("validate legacy mass-change record: %w", err)
		}
	} else if err := doc.validate(); err != nil {
		return nil, false, fmt.Errorf("validate mass-change document: %w", err)
	}
	return doc, legacy, nil
}

// writeMassDocument strictly checks the existing file before publishing. The
// caller owns saveMu serialization; this method takes no Folder locks.
func (f *Folder) writeMassDocument(doc *massDocument) error {
	if f == nil || f.statePath == "" {
		return errors.New("mass-change state path is empty")
	}
	prior, legacy, err := f.readMassDocument()
	if err != nil {
		return fmt.Errorf("existing mass-change document is invalid: %w", err)
	}
	if prior == nil {
		prior = emptyMassDocument()
	} else if legacy {
		epoch := uint64(0)
		if f.store != nil {
			epoch = f.store.state.Control.PeerSetEpoch
		}
		prior, err = migrateMassDocumentV1(prior, epoch)
		if err != nil {
			return fmt.Errorf("migrate existing mass-change document: %w", err)
		}
	}
	if err := f.writeMassDocumentChecked(doc); err != nil {
		if isMassDocumentUncertainWrite(err) {
			_ = f.writeMassDocumentChecked(prior)
		}
		return err
	}
	return nil
}

// writeMassDocumentChecked publishes a document already based on a successful
// strict read. It takes no Folder locks or additional disk reads.
func (f *Folder) writeMassDocumentChecked(doc *massDocument) error {
	if f == nil || f.statePath == "" {
		return errors.New("mass-change state path is empty")
	}
	if massDocumentStringBytes(doc) > massRecordMaxBytes {
		return fmt.Errorf("%w: document string data exceeds %d bytes", ErrMassDocumentCapacity, massRecordMaxBytes)
	}
	if err := doc.validate(); err != nil {
		return fmt.Errorf("invalid mass-change document: %w", err)
	}
	path := f.massRecordPath()
	if massDocumentEmpty(doc) {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove mass-change document: %w", err)
		}
		if err := f.syncMassRecordDir(); err != nil {
			return &massDocumentUncertainWrite{err: fmt.Errorf("mass-change clear durability is uncertain: %w", err)}
		}
		return nil
	}

	marshal := f.persistHooks.marshal
	if marshal == nil {
		marshal = json.Marshal
	}
	data, err := marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal mass-change document: %w", err)
	}
	if len(data) == 0 {
		return errors.New("mass-change document encoded empty")
	}
	if len(data) > massRecordMaxBytes {
		return fmt.Errorf("%w: encoded document size %d exceeds %d bytes", ErrMassDocumentCapacity, len(data), massRecordMaxBytes)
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
	if err := f.persistHooks.durableFileWithOverride(tmp, "mass-change"); err != nil {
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
		return fmt.Errorf("replace mass-change document: %w", err)
	}
	if err := f.syncMassRecordDir(); err != nil {
		return &massDocumentUncertainWrite{err: fmt.Errorf("mass-change rename completed but directory durability is uncertain: %w", err)}
	}
	return nil
}

func massDocumentStringBytes(doc *massDocument) int {
	if doc == nil {
		return 0
	}
	if len(doc.Fences) > massDocumentMaxFences {
		return massRecordMaxBytes + 1
	}
	total := 0
	add := func(value string) bool {
		if len(value) > massRecordMaxBytes-total {
			return false
		}
		total += len(value)
		return true
	}
	if !add(doc.RemovalIntent) {
		return massRecordMaxBytes + 1
	}
	for _, id := range doc.Fences {
		if !add(id) {
			return massRecordMaxBytes + 1
		}
	}
	if doc.Active == nil {
		return total
	}
	r := doc.Active
	for _, value := range []string{
		r.Status.Direction, r.Status.PeerID, r.Status.PeerName, r.Status.State,
		r.Status.Token, r.Status.ReasonCode, r.Status.Reason, r.Source,
		r.Binding.Path, r.RemoteEpoch, r.RequestID, r.Decision, r.Result,
	} {
		if !add(value) {
			return massRecordMaxBytes + 1
		}
	}
	if len(r.Status.DeleteExamples) <= massRecordMaxExamples {
		for _, value := range r.Status.DeleteExamples {
			if !add(value) {
				return massRecordMaxBytes + 1
			}
		}
	}
	if len(r.Status.ReplaceExamples) <= massRecordMaxExamples {
		for _, value := range r.Status.ReplaceExamples {
			if !add(value) {
				return massRecordMaxBytes + 1
			}
		}
	}
	return total
}

func massDocumentWithActiveRecord(doc *massDocument, record *massRecord, membershipEpoch uint64) *massDocument {
	if doc == nil {
		doc = emptyMassDocument()
	}
	next := cloneMassDocument(doc)
	if record == nil {
		next.Active = nil
		next.MembershipEpoch = nil
		return next
	}
	next.Active = cloneMassRecord(record)
	epoch := membershipEpoch
	next.MembershipEpoch = &epoch
	return next
}

func massDocumentEmpty(doc *massDocument) bool {
	return doc != nil && doc.Active == nil && doc.RemovalIntent == "" && len(doc.Fences) == 0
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
	return f.persistHooks.syncDirWithOverride(dir, "mass-change-dir")
}

func decodeMassDocument(data []byte) (*massDocument, bool, error) {
	if len(data) > massRecordMaxBytes {
		return nil, false, fmt.Errorf("%w: encoded document exceeds %d bytes", ErrMassDocumentCapacity, massRecordMaxBytes)
	}
	if !utf8ValidMassDocument(data) {
		return nil, false, errors.New("document is not valid UTF-8")
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return nil, false, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, false, err
	}
	if fields == nil {
		return nil, false, errors.New("document must be a JSON object")
	}
	if err := requireJSONFields(fields, "schema"); err != nil {
		return nil, false, err
	}
	var schema uint32
	if err := json.Unmarshal(fields["schema"], &schema); err != nil {
		return nil, false, fmt.Errorf("schema: %w", err)
	}
	switch schema {
	case massRecordSchema:
		record, err := decodeMassRecord(data)
		if err != nil {
			return nil, false, err
		}
		if err := record.validate(); err != nil {
			return nil, false, fmt.Errorf("validate legacy mass-change record: %w", err)
		}
		return &massDocument{Schema: massRecordSchema, Active: record, Fences: []string{}}, true, nil
	case massDocumentSchema:
		if err := requireExactJSONFields(fields, []string{"schema", "fences"}, []string{"active", "membership_epoch", "removal_intent"}); err != nil {
			return nil, false, err
		}
		if isJSONNull(fields["fences"]) {
			return nil, false, errors.New("fences must be an array, not null")
		}
		doc := emptyMassDocument()
		if err := json.Unmarshal(fields["fences"], &doc.Fences); err != nil {
			return nil, false, fmt.Errorf("fences: %w", err)
		}
		if _, present := fields["active"]; present {
			if isJSONNull(fields["active"]) {
				return nil, false, errors.New("active mass-change record cannot be null")
			}
			raw, err := json.Marshal(fields["active"])
			if err != nil {
				return nil, false, fmt.Errorf("active: %w", err)
			}
			doc.Active, err = decodeMassRecord(raw)
			if err != nil {
				return nil, false, fmt.Errorf("active: %w", err)
			}
		}
		if raw, present := fields["membership_epoch"]; present {
			if isJSONNull(raw) {
				return nil, false, errors.New("membership_epoch cannot be null")
			}
			var epoch uint64
			if err := json.Unmarshal(raw, &epoch); err != nil {
				return nil, false, fmt.Errorf("membership_epoch: %w", err)
			}
			doc.MembershipEpoch = &epoch
		}
		if raw, present := fields["removal_intent"]; present {
			if isJSONNull(raw) {
				return nil, false, errors.New("removal_intent cannot be null")
			}
			if err := json.Unmarshal(raw, &doc.RemovalIntent); err != nil {
				return nil, false, fmt.Errorf("removal_intent: %w", err)
			}
			if !validMassPeerID(doc.RemovalIntent) {
				return nil, false, errors.New("removal_intent must be a canonical full peer ID")
			}
		}
		if err := doc.validate(); err != nil {
			return nil, false, fmt.Errorf("validate mass-change document: %w", err)
		}
		return doc, false, nil
	default:
		return nil, false, fmt.Errorf("unsupported mass-change schema %d", schema)
	}
}

func migrateMassDocumentV1(legacy *massDocument, membershipEpoch uint64) (*massDocument, error) {
	if legacy == nil || legacy.Schema != massRecordSchema || legacy.Active == nil || legacy.MembershipEpoch != nil || legacy.RemovalIntent != "" || len(legacy.Fences) != 0 {
		return nil, errors.New("expected a schema-1 active mass-change record")
	}
	next := emptyMassDocument()
	record := cloneMassRecord(legacy.Active)
	epoch := membershipEpoch
	next.Active = record
	next.MembershipEpoch = &epoch

	state := record.Status.State
	if state == "declined" {
		// Preserve the exact declined candidate as a guard, but invalidate its
		// old request identity and any token while fresh membership is assessed.
		record.Status.Token = ""
		record.RequestID = ""
		record.Decision = "decline"
		return next, next.validate()
	}
	if record.Source == "interrupted_apply" || state == "applying" || state == "interrupted_apply" || state == "waiting_for_history" {
		record.Source = "interrupted_apply"
		record.Status.State = "interrupted_apply"
		record.Status.Token = ""
		record.Status.ReasonCode = "interrupted_apply"
		record.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
		record.RequestID = ""
		record.Decision = "approve"
		record.Result = ""
		return next, next.validate()
	}

	// A schema-1 approval cannot attest membership. Retain the evidence, but
	// require a new assessment before a decision can be acted upon.
	record.Status.State = "stale"
	record.Status.Token = ""
	record.Status.ReasonCode = MassChangeCodeStale
	record.Status.Reason = "The saved candidate lacks trusted membership evidence. Review a fresh assessment."
	record.RequestID = ""
	record.Decision = ""
	record.Result = ""
	return next, next.validate()
}

type massDocumentUncertainWrite struct {
	err error
}

func (e *massDocumentUncertainWrite) Error() string {
	return e.err.Error()
}

func (e *massDocumentUncertainWrite) Unwrap() error {
	return e.err
}

func isMassDocumentUncertainWrite(err error) bool {
	var uncertain *massDocumentUncertainWrite
	return errors.As(err, &uncertain)
}

func sameMassDocumentSnapshot(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() &&
		a.Mode() == b.Mode() && a.ModTime().Equal(b.ModTime())
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func utf8ValidMassDocument(data []byte) bool {
	return utf8.Valid(data)
}
