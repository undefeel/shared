package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sharedir/internal/folder"
	"testing"
	"time"
)

func TestWriteAccountingLogicalSumExcludesPayloadAndCoW(t *testing.T) {
	folderWrites := folder.WriteStats{
		IndexBytes: 1, JournalBytes: 2, IntentBytes: 3, HistoryMetadataBytes: 4,
		HistoryContentBytes: 5, MassDecisionBytes: 6, CloneFallbackBytes: 7,
		DeltaPatchBytes: 8, FullBodyStagingBytes: 9, CoWCloneBytes: 10,
		SingleFetchPayloadBytes: 11, BatchPayloadBytes: 12, DeltaPayloadBytes: 13,
		DeltaNetworkBytesAvoided: 14,
	}
	activityWrites := ActivityWriteStats{Bytes: 15}
	if got, want := logicalWriteBytes(folderWrites, activityWrites), uint64(60); got != want {
		t.Fatalf("logical write sum=%d, want %d", got, want)
	}
}

func TestActivityWriteAccounting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activity.json")
	act := loadActivity(path)
	ev := Event{Time: time.Now(), Kind: "in", Name: "file.txt", Peer: "peer", Size: 7}
	act.add(ev)

	temp := path + ".tmp"
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	if act.flush() {
		t.Fatal("flush reported success for an unwriteable activity path")
	}
	failed := act.WriteStats()
	if failed.WriteAttempts != 1 || failed.WriteFailures != 1 || failed.Bytes != 0 {
		t.Fatalf("failed dirty flush stats=%+v", failed)
	}
	if err := os.Remove(temp); err != nil {
		t.Fatal(err)
	}

	if !act.flush() {
		t.Fatal("flush did not retry after the temporary path became writable")
	}
	written := act.WriteStats()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if written.WriteAttempts != 2 || written.WriteFailures != 1 || written.Bytes != uint64(len(data)) {
		t.Fatalf("successful retry stats=%+v file bytes=%d", written, len(data))
	}
	var got activityFile
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := activityFile{Days: []*Day{{Date: ev.Time.Format(time.DateOnly), In: ev.Size}}, Recent: []Event{ev}}
	if len(got.Days) != 1 || got.Days[0] == nil || *got.Days[0] != *want.Days[0] || len(got.Recent) != 1 {
		t.Fatalf("persisted activity changed: got=%+v want=%+v", got, want)
	}
	gotEvent := got.Recent[0]
	if !gotEvent.Time.Equal(ev.Time) || gotEvent.Kind != ev.Kind || gotEvent.Name != ev.Name || gotEvent.Peer != ev.Peer || gotEvent.Size != ev.Size {
		t.Fatalf("persisted event changed: got=%+v want=%+v", gotEvent, ev)
	}

	act.flush() // clean flush is not a write attempt
	if after := act.WriteStats(); after != written {
		t.Fatalf("clean flush changed stats: before=%+v after=%+v", written, after)
	}
}
