//go:build unix

package evoke

import (
	"errors"
	"testing"
	"time"
)

func TestEmbeddedNATSStoreLock(t *testing.T) {
	dir := t.TempDir()
	first, err := NewEmbeddedNATSStore(dir, NATSStoreConfig{})
	if err != nil {
		t.Fatal(err)
	}

	// flock locks belong to the open file, so a second open in this process
	// conflicts just as another process would.
	if _, err := NewEmbeddedNATSStore(dir, NATSStoreConfig{}); !errors.Is(err, ErrStoreLocked) {
		t.Fatalf("second open: err = %v, want ErrStoreLocked", err)
	}

	// With LockWait, a second open waits for the first to close.
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = first.Close()
	}()
	second, err := NewEmbeddedNATSStore(dir, NATSStoreConfig{LockWait: 10 * time.Second})
	if err != nil {
		t.Fatalf("open while first closes: %v", err)
	}
	_ = second.Close()
}
