package integration

import (
	"bytes"
	"sync"
)

// syncBuffer guards a child process's output. os/exec fills it from its own
// goroutine while tests read it for failure messages and readiness, so the two
// need a lock between them.
type syncBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(p)
}

func (b *syncBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

// Bytes returns a copy, so callers never share the buffer's backing array
// with a concurrent writer.
func (b *syncBuffer) Bytes() []byte {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return bytes.Clone(b.buffer.Bytes())
}
