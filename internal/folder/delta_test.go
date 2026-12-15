package folder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDeltaSuccessRejectsSubstitutedTemp(t *testing.T) {
	n := newNode(t, "A")
	defer n.f.Close()
	base := bytes.Repeat([]byte{1}, 8<<20)
	target := bytes.Clone(base)
	copy(target[DeltaBlockSize:2*DeltaBlockSize], bytes.Repeat([]byte{2}, DeltaBlockSize))
	path := filepath.Join(n.f.Root, "x")
	if err := os.WriteFile(path, base, 0600); err != nil {
		t.Fatal(err)
	}
	if err := n.f.Scan(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(target)
	fi := FileInfo{Name: "x", Hash: hex.EncodeToString(sum[:]), Size: int64(len(target))}
	ctx := WithDeltaFetcher(context.Background(), func(_ context.Context, _ DeltaRequest, emit func(DeltaBlock) error) error {
		if err := emit(DeltaBlock{Offset: DeltaBlockSize, Data: target[DeltaBlockSize : 2*DeltaBlockSize]}); err != nil {
			return err
		}
		entries, err := os.ReadDir(n.f.Root)
		if err != nil {
			return err
		}
		var temp string
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), tmpPrefix) {
				if temp != "" {
					return errors.New("multiple staging leaves")
				}
				temp = filepath.Join(n.f.Root, entry.Name())
			}
		}
		if temp == "" {
			return errors.New("missing staging leaf")
		}
		if err := os.Remove(temp); err != nil {
			return err
		}
		if err := os.WriteFile(temp, []byte("replacement"), 0600); err != nil {
			return err
		}
		return nil
	})
	_, err := n.f.downloadOrReuse(ctx, n.f.root, fi, func(context.Context, FileInfo, io.Writer) error {
		t.Fatal("full fallback ran after cleanup identity mismatch")
		return nil
	})
	if !errors.Is(err, errCloneChanged) {
		t.Fatalf("delta error=%v, want cleanup identity mismatch", err)
	}
	entries, err := os.ReadDir(n.f.Root)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), tmpPrefix) {
			body, err := os.ReadFile(filepath.Join(n.f.Root, entry.Name()))
			if err == nil && string(body) == "replacement" {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("substituted delta temp was removed")
	}
	stats := n.f.WriteStats()
	if stats.DeltaPatchBytes != DeltaBlockSize || stats.DeltaPayloadBytes != DeltaBlockSize || stats.DeltaNetworkBytesAvoided != 0 {
		t.Fatalf("failed substituted delta stats=%+v", stats)
	}
}

func TestDeltaStaging(t *testing.T) {
	for _, mode := range []string{"valid", "overfetch", "grow", "shrink", "mutated", "corrupt", "missing", "absent", "small"} {
		t.Run(mode, func(t *testing.T) {
			n := newNode(t, "A")
			defer n.f.Close()
			base := bytes.Repeat([]byte{1}, 8<<20)
			target := bytes.Clone(base)
			copy(target[DeltaBlockSize:2*DeltaBlockSize], bytes.Repeat([]byte{2}, DeltaBlockSize))
			if mode == "grow" {
				target = append(target, bytes.Repeat([]byte{3}, DeltaBlockSize)...)
			}
			if mode == "shrink" {
				base = append(base, bytes.Repeat([]byte{3}, DeltaBlockSize)...)
			}
			if mode == "small" {
				target = []byte("small")
			}
			path := filepath.Join(n.f.Root, "x")
			if e := os.WriteFile(path, base, 0600); e != nil {
				t.Fatal(e)
			}
			if e := n.f.Scan(); e != nil {
				t.Fatal(e)
			}
			old, _ := os.Stat(path)
			h := sha256.Sum256(target)
			fi := FileInfo{Name: "x", Hash: hex.EncodeToString(h[:]), Size: int64(len(target))}
			calls, deltaCalls := 0, 0
			fetch := func(_ context.Context, _ FileInfo, w io.Writer) error { calls++; _, e := w.Write(target); return e }
			ctx := context.Background()
			if mode != "absent" {
				ctx = WithDeltaFetcher(ctx, func(_ context.Context, req DeltaRequest, emit func(DeltaBlock) error) error {
					deltaCalls++
					if req.BaseSize != int64(len(base)) || len(req.Blocks) != int((int64(len(base))+DeltaBlockSize-1)/DeltaBlockSize) {
						return errors.New("bad request")
					}
					if mode == "mutated" {
						if e := os.WriteFile(path, bytes.Repeat([]byte{4}, len(base)), 0600); e != nil {
							return e
						}
					}
					if mode == "missing" {
						return nil
					}
					if mode == "corrupt" {
						return emit(DeltaBlock{Offset: DeltaBlockSize, Data: bytes.Repeat([]byte{9}, DeltaBlockSize)})
					}
					if mode == "overfetch" {
						for range 9 {
							if e := emit(DeltaBlock{Offset: DeltaBlockSize, Data: target[DeltaBlockSize : 2*DeltaBlockSize]}); e != nil {
								return e
							}
						}
						return nil
					}
					if e := emit(DeltaBlock{Offset: DeltaBlockSize, Data: target[DeltaBlockSize : 2*DeltaBlockSize]}); e != nil {
						return e
					}
					if mode == "grow" {
						return emit(DeltaBlock{Offset: 8 << 20, Data: target[8<<20:]})
					}
					return nil
				})
			}
			tmp, e := n.f.downloadOrReuse(ctx, n.f.root, fi, fetch)
			if e != nil {
				t.Fatal(e)
			}
			defer tmp.close()
			stats := n.f.WriteStats()
			if mode == "valid" {
				if stats.DeltaPatchBytes != DeltaBlockSize || stats.DeltaPayloadBytes != DeltaBlockSize || stats.DeltaNetworkBytesAvoided != 7<<20 {
					t.Fatalf("verified delta stats=%+v", stats)
				}
			}
			if mode == "corrupt" {
				if stats.DeltaPatchBytes != DeltaBlockSize || stats.DeltaPayloadBytes != DeltaBlockSize || stats.DeltaNetworkBytesAvoided != 0 {
					t.Fatalf("rejected delta stats=%+v", stats)
				}
				if stats.FullBodyStagingBytes != uint64(len(target)) || stats.SingleFetchPayloadBytes != uint64(len(target)) {
					t.Fatalf("failed delta fallback stats=%+v, want separate full-body counts of %d", stats, len(target))
				}
			}
			if mode == "overfetch" {
				wantBytes := uint64(9 * DeltaBlockSize)
				if stats.DeltaPatchBytes != wantBytes || stats.DeltaPayloadBytes != wantBytes || stats.DeltaNetworkBytesAvoided != 0 {
					t.Fatalf("overfetch delta stats=%+v", stats)
				}
			}
			b, e := os.ReadFile(filepath.Join(n.f.Root, tmp.name))
			if e != nil || !bytes.Equal(b, target) {
				t.Fatal("wrong staging bytes", e)
			}
			st, e := os.Stat(filepath.Join(n.f.Root, tmp.name))
			if e != nil || os.SameFile(st, old) {
				t.Fatal("staging shares live inode")
			}
			fallback := mode == "mutated" || mode == "corrupt" || mode == "missing" || mode == "absent" || mode == "small"
			if fallback != (calls == 1) {
				t.Fatalf("fallback calls=%d", calls)
			}
			wantDelta := mode != "absent" && mode != "small"
			if wantDelta != (deltaCalls == 1) {
				t.Fatalf("delta calls=%d", deltaCalls)
			}
		})
	}
}
