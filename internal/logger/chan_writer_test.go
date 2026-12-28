package logger

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

func TestSubscriptionBoundedAndIsolated(t *testing.T) {
	line := []byte("hello\r\n")
	if n := testing.AllocsPerRun(100, func() { ChanWriter.Write(line) }); n != 0 {
		t.Fatalf("idle capture allocated %v times", n)
	}
	slow, fast := Subscribe(), Subscribe()
	defer slow.Close()
	defer fast.Close()
	for i := 0; i < queueSize+3; i++ {
		n, err := ChanWriter.Write(line)
		if n != len(line) || err != nil {
			t.Fatalf("Write: %d, %v", n, err)
		}
		line[0] = 'X'
		if got := <-fast.Entries(); got != "[DRIVERBOX] hello" {
			t.Fatal(got)
		}
		line[0] = 'h'
	}
	if slow.TakeDropped() != 3 || slow.TakeDropped() != 0 || fast.TakeDropped() != 0 {
		t.Fatal("incorrect loss counters")
	}
	slow.Close()
	slow.Close()
	for msg := range slow.Entries() {
		if msg != "[DRIVERBOX] hello" {
			t.Fatal(msg)
		}
	}
	ChanWriter.Write(bytes.Repeat([]byte("测"), maxRecordBytes))
	msg := <-fast.Entries()
	if !utf8.ValidString(msg) || !strings.HasSuffix(msg, "...(truncated)") || len(msg) > maxRecordBytes+len("...(truncated)") {
		t.Fatalf("bad truncation: %d", len(msg))
	}
}

func TestSubscriptionConcurrentShutdown(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 2000; j++ {
				ChanWriter.Write([]byte("log\n"))
			}
		}()
	}
	for i := 0; i < 100; i++ {
		sub := Subscribe()
		wg.Add(1)
		go func() { defer wg.Done(); sub.Close() }()
		sub.Close()
	}
	wg.Wait()
	if subscriptions.active.Load() {
		t.Fatal("capture still active")
	}
}
