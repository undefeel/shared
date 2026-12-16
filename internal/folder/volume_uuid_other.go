//go:build !darwin

package folder

import "os"

// rootVolumeUUID reports no volume UUID on platforms that have no way to read
// one from a descriptor. Callers fall back to strict device matching.
func rootVolumeUUID(file *os.File) (string, error) {
	_ = file
	return "", nil
}
