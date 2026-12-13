package storage

import (
	"os"

	"golang.org/x/sys/windows"
)

// Lock the first byte, even on an empty WAL. Closing the handle releases it.
func lockWAL(file *os.File) error {
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &windows.Overlapped{})
}
