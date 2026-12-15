package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"sync/atomic"
)

const (
	DeltaMinSize   = 8 << 20
	DeltaBlockSize = 1 << 20
	DeltaMaxBlocks = 65536
)

// DeltaRequest identifies the target and the receiver's base block signatures.
type DeltaRequest struct {
	Protocol   int      `json:"protocol"`
	Name       string   `json:"name"`
	TargetHash string   `json:"targetHash"`
	TargetSize int64    `json:"targetSize"`
	BaseHash   string   `json:"baseHash"`
	BaseSize   int64    `json:"baseSize"`
	BlockSize  int64    `json:"blockSize"`
	Blocks     []string `json:"blocks"`
}

// DeltaBlock is a verified target block at an absolute file offset.
type DeltaBlock struct {
	Offset int64
	Data   []byte
}

type DeltaFetcher func(context.Context, DeltaRequest, func(DeltaBlock) error) error

type deltaFetcherKey struct{}

// WithDeltaFetcher makes an optional delta transport available during apply.
func WithDeltaFetcher(ctx context.Context, fetch DeltaFetcher) context.Context {
	return context.WithValue(ctx, deltaFetcherKey{}, fetch)
}

// downloadDelta builds only in private staging and falls back on any untrusted
// transport or changing-base result.
func (f *Folder) downloadDelta(ctx context.Context, root *rootFS, fi FileInfo) (payload *stagedPayload, ok bool, err error) {
	fetch, _ := ctx.Value(deltaFetcherKey{}).(DeltaFetcher)
	if fetch == nil || fi.Size < DeltaMinSize || fi.Size > int64(DeltaMaxBlocks)*DeltaBlockSize || !validSHA256(fi.Hash) {
		return nil, false, nil
	}
	var base FileInfo
	f.mu.Lock()
	if cur := f.files[fi.Name]; cur != nil && !cur.Deleted {
		base = *cur
	}
	f.mu.Unlock()
	if base.Name == "" || base.Size < 0 || base.Size > int64(DeltaMaxBlocks)*DeltaBlockSize || !validDisk(base.Name, base.diskPath()) {
		return nil, false, nil
	}
	src, e := root.openRead(base.diskPath())
	if e != nil {
		return nil, false, nil
	}
	defer func() {
		if src != nil {
			_ = src.Close()
		}
	}()
	hash, st, _, e := stableHash(src)
	if e != nil || hash != base.Hash || st.Size() != base.Size {
		return nil, false, nil
	}
	blocks := make([]string, 0, (base.Size+DeltaBlockSize-1)/DeltaBlockSize)
	buf := make([]byte, DeltaBlockSize)
	for off := int64(0); off < base.Size; off += DeltaBlockSize {
		n := base.Size - off
		if n > DeltaBlockSize {
			n = DeltaBlockSize
		}
		if _, e = src.ReadAt(buf[:n], off); e != nil {
			return nil, false, nil
		}
		h := sha256.Sum256(buf[:n])
		blocks = append(blocks, hex.EncodeToString(h[:]))
	}
	if _, e = src.Seek(0, 0); e != nil {
		return nil, false, nil
	}
	again, now, _, e := stableHash(src)
	if e != nil || again != hash || !sameFileInfo(st, now) {
		return nil, false, nil
	}
	name := tmpPrefix + captureToken()
	parent, leaf, e := root.parent(name, false)
	if e != nil {
		return nil, false, e
	}
	dst, e := root.cloneFileWithAccounting(src, name, base.Size, f.persistHooks.writeAccounting)
	if e != nil {
		_ = parent.Close()
		if errors.Is(e, errCloneChanged) {
			return nil, false, nil
		}
		return nil, false, e
	}
	cleanupExpected := dst
	var identity *os.File
	keep := false
	defer func() {
		if !keep {
			if cleanupErr := removeHistoryClone(parent, leaf, cleanupExpected); cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
			}
			name = ""
		}
		if dst != nil {
			_ = dst.Close()
		}
		if identity != nil {
			_ = identity.Close()
		}
		if parent != nil {
			_ = parent.Close()
		}
	}()
	identity, e = duplicateCloseOnExec(dst)
	if e != nil {
		return nil, false, e
	}
	cleanupExpected = identity
	req := DeltaRequest{Protocol: 2, Name: fi.Name, TargetHash: fi.Hash, TargetSize: fi.Size, BaseHash: hash, BaseSize: base.Size, BlockSize: DeltaBlockSize, Blocks: blocks}
	var received atomic.Uint64
	e = fetch(ctx, req, func(b DeltaBlock) error {
		received.Add(uint64(len(b.Data)))
		f.persistHooks.writeAccounting.addDeltaPayloadBytes(len(b.Data))
		if b.Offset < 0 || b.Offset > fi.Size || int64(len(b.Data)) > fi.Size-b.Offset {
			return errors.New("invalid delta block")
		}
		n, e := dst.WriteAt(b.Data, b.Offset)
		f.persistHooks.writeAccounting.addDeltaPatchBytes(n)
		if e == nil && n != len(b.Data) {
			e = io.ErrShortWrite
		}
		return e
	})
	if e == nil {
		e = dst.Truncate(fi.Size)
	}
	if e == nil {
		_, e = dst.Seek(0, 0)
	}
	if e == nil {
		var got string
		var info os.FileInfo
		got, info, _, e = stableHash(dst)
		if e == nil && (got != fi.Hash || info.Size() != fi.Size) {
			e = errCloneChanged
		}
	}
	if e == nil {
		_, e = src.Seek(0, 0)
	}
	if e == nil {
		var got string
		var info os.FileInfo
		got, info, _, e = stableHash(src)
		if e == nil && (got != hash || !sameFileInfo(st, info)) {
			e = errCloneChanged
		}
	}
	if closeErr := dst.Close(); e == nil {
		e = closeErr
	}
	dst = nil
	if closeErr := src.Close(); e == nil {
		e = closeErr
	}
	src = nil
	if e == nil {
		e = verifyCloneLeaf(parent, leaf, identity)
	}
	if e != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, nil
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	keep = true
	f.persistHooks.writeAccounting.addDeltaNetworkBytesAvoided(fi.Size, received.Load())
	payload = &stagedPayload{name: name, parent: parent, leaf: leaf, identity: identity, transferable: true}
	parent = nil
	identity = nil
	return payload, true, nil
}
