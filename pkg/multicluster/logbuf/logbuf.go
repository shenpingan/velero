// Package logbuf collects log lines produced during a backup or restore so
// that they can be uploaded next to the backup in object storage (Velero
// writes <backup>-logs.gz in the same directory).
package logbuf

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// Buffer is a concurrency-safe in-memory log collector.
type Buffer struct {
	mu    sync.Mutex
	lines []string
	now   func() time.Time
}

// New returns an empty Buffer.
func New() *Buffer {
	return &Buffer{now: time.Now}
}

func (b *Buffer) add(level, format string, args ...interface{}) {
	line := fmt.Sprintf("%s level=%s msg=%q", b.now().UTC().Format(time.RFC3339), level, fmt.Sprintf(format, args...))
	b.mu.Lock()
	b.lines = append(b.lines, line)
	b.mu.Unlock()
}

// Infof records an informational line.
func (b *Buffer) Infof(format string, args ...interface{}) { b.add("info", format, args...) }

// Warnf records a warning line.
func (b *Buffer) Warnf(format string, args ...interface{}) { b.add("warning", format, args...) }

// Errorf records an error line.
func (b *Buffer) Errorf(format string, args ...interface{}) { b.add("error", format, args...) }

// Lines returns a copy of all recorded lines.
func (b *Buffer) Lines() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.lines))
	copy(out, b.lines)
	return out
}

// String returns all recorded lines separated by newlines, ending with a newline.
func (b *Buffer) String() string {
	lines := b.Lines()
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}
