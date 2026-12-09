//go:build !unix

package evoke

import (
	"errors"
	"os"
	"time"
)

// ErrStoreLocked is returned by NewEmbeddedNATSStore when another process
// has the store directory open. Locking is only implemented on unix.
var ErrStoreLocked = errors.New("evoke: store directory is in use by another process")

func lockStoreDir(dir string, wait time.Duration) (*os.File, error) {
	return nil, nil
}
