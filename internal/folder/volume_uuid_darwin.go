//go:build darwin

package folder

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The kernel prefixes every getattrlist response with the used length as a
// uint32 and then appends the requested attribute values, 4-byte aligned.
// ATTR_VOL_UUID is a uuid_t, exactly 16 raw bytes.
const (
	volumeUUIDAttrSize = 16
	volumeUUIDResponse = 4 + volumeUUIDAttrSize
	// volumeUUIDHeader is a response carrying the length word and no values.
	volumeUUIDHeader = 4
)

// rootVolumeUUID returns the 128-bit volume UUID of the filesystem holding
// file, as 32 lowercase hex digits without dashes. It queries the pinned
// descriptor with fgetattrlist, so a rename or mount-point change cannot
// redirect the lookup and no path or subprocess is involved. The caller keeps
// file open for the duration of the call; this function neither duplicates nor
// closes the descriptor.
//
// A filesystem that explicitly reports no volume UUID (ENOTSUP, or a response
// without the attribute, or an all-zero UUID) yields "" and nil so callers can
// keep strict device matching. Any other failure is returned as an error.
func rootVolumeUUID(file *os.File) (string, error) {
	if file == nil {
		return "", errors.New("volume uuid: nil file")
	}
	fd := file.Fd()
	if fd == ^uintptr(0) {
		return "", fmt.Errorf("volume uuid: %w", os.ErrClosed)
	}
	attr := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Volattr:     unix.ATTR_VOL_INFO | unix.ATTR_VOL_UUID,
	}
	var buf [volumeUUIDResponse]byte
	_, _, errno := syscall.Syscall6(syscall.SYS_FGETATTRLIST,
		fd,
		uintptr(unsafe.Pointer(&attr)),
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(len(buf)),
		0, // options
		0)
	runtime.KeepAlive(file)
	if errno != 0 {
		if errors.Is(errno, unix.ENOTSUP) {
			return "", nil
		}
		return "", fmt.Errorf("volume uuid: fgetattrlist: %w", errno)
	}
	length := *(*uint32)(unsafe.Pointer(&buf[0]))
	switch length {
	case uint32(volumeUUIDResponse):
	case uint32(volumeUUIDHeader):
		return "", nil
	default:
		return "", fmt.Errorf("volume uuid: unexpected attribute response length %d", length)
	}
	var uuid [volumeUUIDAttrSize]byte
	copy(uuid[:], buf[volumeUUIDHeader:])
	if uuid == ([volumeUUIDAttrSize]byte{}) {
		return "", nil
	}
	return hex.EncodeToString(uuid[:]), nil
}
