//go:build unix

package evoke

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// ErrStoreLocked is returned by NewEmbeddedNATSStore when another process
// has the store directory open.
var ErrStoreLocked = errors.New("evoke: store directory is in use by another process")

// lockStoreDir takes an exclusive lock on dir, waiting up to wait for another
// holder to let go. Two embedded servers writing one JetStream store corrupt
// it: both append, and the stream state stops matching its message blocks.
// The kernel releases the lock when the process exits, however it exits.
func lockStoreDir(dir string, wait time.Duration) (*os.File, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, fmt.Errorf("lock %s: %w", dir, err)
		}
		if !time.Now().Before(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %s", ErrStoreLocked, dir)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
