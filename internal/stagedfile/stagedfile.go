package stagedfile

import (
	"errors"
	"io/fs"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	Grace         = time.Hour
	sweepInterval = 15 * time.Minute
)

type Folder struct {
	Root     string
	Prefixes []string
	swept    atomic.Int64
}

func (f *Folder) Create(dir, pattern string) (*os.File, error) {
	now := time.Now()
	if last := f.swept.Load(); now.UnixNano()-last >= int64(sweepInterval) && f.swept.CompareAndSwap(last, now.UnixNano()) {
		_, _ = f.RemoveAbandoned(now)
	}
	file, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	if err := hold(file); err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return nil, err
	}
	return file, nil
}

func (f *Folder) RemoveAbandoned(now time.Time) (int, error) {
	root, err := os.OpenRoot(f.Root)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	removed := 0
	err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if entry.IsDir() || !f.staged(entry.Name()) {
			return nil
		}
		info, err := entry.Info()
		if err != nil || now.Sub(info.ModTime()) < Grace {
			return nil
		}
		file, err := root.Open(path)
		if err != nil {
			return nil
		}
		defer func() { _ = file.Close() }()
		if hold(file) != nil {
			return nil
		}
		if root.Remove(path) == nil {
			removed++
		}
		return nil
	})
	return removed, err
}

func (f *Folder) staged(name string) bool {
	for _, prefix := range f.Prefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func hold(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) //nolint:gosec
}
