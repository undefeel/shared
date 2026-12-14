package folder

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"sort"
)

type massCounts struct {
	BaselineFiles                   int
	DeleteCount, ReplaceCount       int
	DeleteExamples, ReplaceExamples []string
}

// exceeded reports whether either destructive category independently exceeds
// the approved 20% or 1000-file limit.
func (c massCounts) exceeded() bool {
	if c.BaselineFiles <= 0 {
		return false
	}
	limit := c.BaselineFiles / 5
	return c.DeleteCount > limit || c.DeleteCount > 1000 ||
		c.ReplaceCount > limit || c.ReplaceCount > 1000
}

// classifyMassChanges compares the caller-filtered candidate with the accepted
// local index. Omitted selected records are not deletions; callers must include
// only changes that production decision logic would apply.
func classifyMassChanges(live map[string]*FileInfo, selected []FileInfo) (massCounts, error) {
	counts := massCounts{}
	for name, fi := range live {
		if !validName(name) || fi == nil || fi.Name != name {
			return massCounts{}, fmt.Errorf("invalid mass-change baseline record %q", name)
		}
		if !fi.Deleted {
			counts.BaselineFiles++
		}
	}

	canonical, err := canonicalMassRecords(selected)
	if err != nil {
		return massCounts{}, err
	}
	for _, fi := range canonical {
		prior := live[fi.Name]
		if prior == nil || prior.Deleted {
			continue
		}
		switch {
		case fi.Deleted:
			counts.DeleteCount++
			if len(counts.DeleteExamples) < 10 {
				counts.DeleteExamples = append(counts.DeleteExamples, fi.Name)
			}
		case fi.Hash != prior.Hash:
			counts.ReplaceCount++
			if len(counts.ReplaceExamples) < 10 {
				counts.ReplaceExamples = append(counts.ReplaceExamples, fi.Name)
			}
		}
	}
	return counts, nil
}

const massDigestDomain = "sharedir/mass-change-digest/v1\x00"

// massDigest hashes the canonical synchronization-relevant identity of a
// candidate. Local Disk mappings and StoreDeletedAt bookkeeping are excluded.
func massDigest(records []FileInfo) ([32]byte, error) {
	canonical, err := canonicalMassRecords(records)
	if err != nil {
		return [32]byte{}, err
	}

	h := sha256.New()
	_, _ = h.Write([]byte(massDigestDomain))
	writeMassUint64(h, uint64(len(canonical)))
	for _, fi := range canonical {
		writeMassString(h, fi.Name)
		writeMassString(h, fi.Hash)
		writeMassBool(h, fi.Deleted)
		writeMassInt64(h, fi.Size)
		writeMassBool(h, fi.Exec)
		writeMassInt64(h, fi.ModTime)

		peers := make([]string, 0, len(fi.Version))
		for peer := range fi.Version {
			peers = append(peers, peer)
		}
		sort.Strings(peers)
		writeMassUint64(h, uint64(len(peers)))
		for _, peer := range peers {
			writeMassString(h, peer)
			writeMassUint64(h, fi.Version[peer])
		}
	}

	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func canonicalMassRecords(records []FileInfo) ([]FileInfo, error) {
	if len(records) == 0 {
		return nil, nil
	}
	ordered := append([]FileInfo(nil), records...)
	for _, fi := range ordered {
		if !validName(fi.Name) {
			return nil, fmt.Errorf("unsafe mass-change path %q", fi.Name)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].Name < ordered[j].Name
	})

	unique := 0
	for _, fi := range ordered {
		if unique > 0 && ordered[unique-1].Name == fi.Name {
			if !sameMassRecord(ordered[unique-1], fi) {
				return nil, fmt.Errorf("contradictory mass-change records for %q", fi.Name)
			}
			continue
		}
		ordered[unique] = fi
		unique++
	}
	return ordered[:unique], nil
}

func sameMassRecord(a, b FileInfo) bool {
	if a.Name != b.Name || a.Hash != b.Hash || a.Deleted != b.Deleted ||
		a.Size != b.Size || a.Exec != b.Exec || a.ModTime != b.ModTime || len(a.Version) != len(b.Version) {
		return false
	}
	for peer, counter := range a.Version {
		if b.Version[peer] != counter {
			return false
		}
	}
	return true
}

func writeMassString(h hash.Hash, value string) {
	writeMassUint64(h, uint64(len(value)))
	_, _ = h.Write([]byte(value))
}

func writeMassBool(h hash.Hash, value bool) {
	if value {
		_, _ = h.Write([]byte{1})
		return
	}
	_, _ = h.Write([]byte{0})
}

func writeMassInt64(h hash.Hash, value int64) {
	writeMassUint64(h, uint64(value))
}

func writeMassUint64(h hash.Hash, value uint64) {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	_, _ = h.Write(encoded[:])
}
