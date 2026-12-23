package observability

import (
	"errors"
	"fmt"
	"os"
	"sync"
)

const traceFileMaxBytes int64 = 8 << 20
const traceFileBackups = 2

// This writer fails a rotation/write instead of appending beyond its budget.
// File operations are serialized; no descriptor remains open across rotations.
type traceFileWriter struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
	backups  int
}

func (w *traceFileWriter) cleanOversized() error {
	for i := 0; i <= w.backups; i++ {
		path := w.path
		if i > 0 {
			path = fmt.Sprintf("%s.%d", w.path, i)
		}
		stat, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if stat.Size() > w.maxBytes {
			if err := os.Remove(path); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *traceFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if int64(len(p)) > w.maxBytes {
		return 0, fmt.Errorf("trace record exceeds file size budget")
	}
	stat, err := os.Stat(w.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	if stat != nil && stat.Size()+int64(len(p)) > w.maxBytes {
		for i := w.backups; i > 0; i-- {
			from := w.path
			if i > 1 {
				from = fmt.Sprintf("%s.%d", w.path, i-1)
			}
			if err := os.Rename(from, fmt.Sprintf("%s.%d", w.path, i)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
		}
	}
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := file.Write(p)
	return n, errors.Join(err, file.Close())
}
