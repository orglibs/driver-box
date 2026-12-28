package logger

import (
	"bytes"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

const (
	queueSize      = 128
	maxRecordBytes = 4 << 10
)

// Each Write is a complete event, including any Zap stack trace. Prefixes are
// for subscribers only; the original local output is unchanged.
type sourceWriter string

const ChanWriter sourceWriter = "[DRIVERBOX] "

func ProtocolOutput(source string) io.Writer {
	return io.MultiWriter(sourceWriter("["+source+"] "), os.Stdout)
}

var subscriptions = struct {
	sync.RWMutex
	active  atomic.Bool
	clients map[*Subscription]struct{}
}{clients: make(map[*Subscription]struct{})}

// Subscription owns a bounded queue. Only the publisher closes it.
type Subscription struct {
	entries chan string
	dropped atomic.Uint64
}

func Subscribe() *Subscription {
	s := &Subscription{entries: make(chan string, queueSize)}
	subscriptions.Lock()
	subscriptions.clients[s] = struct{}{}
	subscriptions.active.Store(true)
	subscriptions.Unlock()
	return s
}

// Entries returns immutable, source-prefixed events without the final newline.
func (s *Subscription) Entries() <-chan string { return s.entries }

// TakeDropped returns and resets the number of events lost to queue saturation.
func (s *Subscription) TakeDropped() uint64 { return s.dropped.Swap(0) }

// Close stops delivery and closes Entries. Repeated calls are safe.
func (s *Subscription) Close() {
	subscriptions.Lock()
	defer subscriptions.Unlock()
	if _, ok := subscriptions.clients[s]; ok {
		delete(subscriptions.clients, s)
		subscriptions.active.Store(len(subscriptions.clients) != 0)
		close(s.entries)
	}
}

func (w sourceWriter) Write(p []byte) (int, error) {
	n := len(p)
	if !subscriptions.active.Load() || n == 0 {
		return n, nil
	}
	// Serialize with Close, never with the consumer or local I/O. Zap reuses p
	// immediately after Write, so share only an owned string between queues.
	subscriptions.RLock()
	defer subscriptions.RUnlock()
	var msg string
	for s := range subscriptions.clients {
		if len(s.entries) == cap(s.entries) {
			s.dropped.Add(1)
			continue
		}
		if msg == "" {
			line := bytes.TrimSuffix(bytes.TrimSuffix(p, []byte("\n")), []byte("\r"))
			if len(line) == 0 {
				break
			}
			if end := maxRecordBytes - len(w); len(line) > end {
				for end > 0 && !utf8.RuneStart(line[end]) {
					end--
				}
				msg = string(w) + string(line[:end]) + "...(truncated)"
			} else {
				msg = string(w) + string(line)
			}
		}
		select {
		case s.entries <- msg:
		default:
			s.dropped.Add(1)
		}
	}
	return n, nil
}
