package internal

import (
	"bytes"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestReverseLateWarningLogs(t *testing.T) {
	if os.Getenv("DRIVERBOX_LATE_WARNING_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestReverseLateWarningLogs$", "-test.timeout=30s", "-test.v")
		cmd.Env = append(os.Environ(), "DRIVERBOX_LATE_WARNING_CHILD=1")
		cmd.Dir = t.TempDir()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("late warning suite: %v\n%s", err, out)
		}
		return
	}
	// Install once before any Shadow timers/events start; never race global
	// logger replacement against tests that have asynchronous callbacks.
	level := zap.NewAtomicLevelAt(zap.InfoLevel)
	core, logs := observer.New(level)
	logger.Logger = zap.New(core)
	t.Run("first-and-summary-boundary", testReverseLateWarningBoundaries)
	t.Run("device-isolation-and-concurrency", testReverseLateWarningConcurrency)
	t.Run("real-read-and-reconnect", func(t *testing.T) { testReverseLateWarningReadAndReconnect(t, logs, level) })
	t.Run("collector-flushes-tail", func(t *testing.T) { testReverseLateWarningCollectorFlush(t, logs) })
}

func lateWarns(logs *observer.ObservedLogs, deviceID string) []observer.LoggedEntry {
	return logs.FilterMessage(reverseLateWarnMessage).FilterLevelExact(zap.WarnLevel).
		FilterField(zap.String("deviceId", deviceID)).All()
}

func testReverseLateWarningBoundaries(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	log := zap.New(core)
	d := &reverseLateDiagnostics{connectionKey: "pile", deviceID: "A"}
	base := time.Now()
	d.discarded(log, 3898, 3899, base)
	entries := lateWarns(logs, "A")
	if len(entries) != 1 {
		t.Fatal("first discarded response did not immediately warn", entries)
	}
	fields := entries[0].ContextMap()
	if fields["newDiscards"] != uint64(1) || fields["totalDiscards"] != uint64(1) || fields["summary"] != false ||
		fields["expiredTxnID"] != uint16(3898) || fields["currentTxnID"] != uint16(3899) ||
		fields["connectionKey"] != "pile" || fields["action"] != "discard-and-continue-waiting" {
		t.Fatal("first warning did not describe a discarded response", fields)
	}
	d.discarded(log, 3900, 3901, base.Add(time.Second))
	d.discarded(log, 3902, 3903, base.Add(29*time.Second))
	d.flush(log, base.Add(30*time.Second-time.Nanosecond))
	if len(lateWarns(logs, "A")) != 1 {
		t.Fatal("warning repeated before 30 seconds")
	}
	d.flush(log, base.Add(30*time.Second))
	entries = lateWarns(logs, "A")
	if len(entries) != 2 {
		t.Fatal("suppressed tail was not summarized at the boundary", entries)
	}
	fields = entries[1].ContextMap()
	if fields["newDiscards"] != uint64(2) || fields["totalDiscards"] != uint64(3) || fields["summary"] != true ||
		fields["expiredTxnID"] != uint16(3902) || fields["currentTxnID"] != uint16(3903) ||
		fields["lastDiscardAge"] != time.Second {
		t.Fatal("summary counters or latest transaction pair are incorrect", fields)
	}
	d.flush(log, base.Add(time.Minute))
	if len(lateWarns(logs, "A")) != 2 {
		t.Fatal("empty summary caused repeated warnings")
	}
	d.discarded(log, 3904, 3905, base.Add(time.Minute))
	entries = lateWarns(logs, "A")
	if len(entries) != 3 || entries[2].ContextMap()["newDiscards"] != uint64(1) || entries[2].ContextMap()["totalDiscards"] != uint64(4) {
		t.Fatal("next late response did not flush the elapsed warning window", entries)
	}
}

func testReverseLateWarningConcurrency(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	log := zap.New(core)
	a := &reverseLateDiagnostics{deviceID: "A"}
	b := &reverseLateDiagnostics{deviceID: "B"}
	base := time.Now()
	const workers, each = 6, 100
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				a.discarded(log, uint16(j), uint16(j+1), base)
				a.flush(log, base.Add(time.Second))
			}
		}()
	}
	wg.Wait()
	b.discarded(log, 1, 2, base)
	if len(lateWarns(logs, "A")) != 1 || len(lateWarns(logs, "B")) != 1 {
		t.Fatal("one device suppressed another device or concurrent warnings escaped the limit")
	}
	a.flush(log, base.Add(30*time.Second))
	entries := lateWarns(logs, "A")
	if len(entries) != 2 || entries[1].ContextMap()["newDiscards"] != uint64(workers*each-1) ||
		entries[1].ContextMap()["totalDiscards"] != uint64(workers*each) {
		t.Fatal("concurrent discarded-response counts were lost", entries)
	}
}

func testReverseLateWarningReadAndReconnect(t *testing.T, logs *observer.ObservedLogs, level zap.AtomicLevel) {
	raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
	rc, first, _, id := recoveryFixture(t, raw)
	lateTimedOutRead(t, rc, id)
	raw.reader = bytes.NewReader(append(protocolLogTestFrame(1, 1, 3, 2, 0, 7), protocolLogTestFrame(2, 1, 3, 2, 0, 8)...))
	values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 1)
	if err != nil || len(values) != 1 || values[0] != 8 || len(lateWarns(logs, id)) != 1 {
		t.Fatal("real late-response path did not emit a visible warning or returned wrong data", values, err)
	}
	if logs.FilterMessage(reverseLateWarnMessage).FilterLevelExact(zap.DebugLevel).Len() != 0 {
		t.Fatal("per-frame Debug appeared at normal Info level")
	}
	fresh := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
	replacement := &reverseSession{conn: fresh, timeout: time.Second}
	if !rc.registerSession(id, replacement) || replacement.lateLog != first.lateLog || len(replacement.expired) != 0 {
		t.Fatal("replacement lost device warning state or inherited protocol history")
	}
	lateTimedOutRead(t, rc, id)
	fresh.reader = bytes.NewReader(append(protocolLogTestFrame(1, 1, 3, 2, 0, 9), protocolLogTestFrame(2, 1, 3, 2, 0, 10)...))
	level.SetLevel(zap.DebugLevel)
	defer level.SetLevel(zap.InfoLevel)
	if err := recoveryRead(rc, id); err != nil || len(lateWarns(logs, id)) != 1 {
		t.Fatal("reconnect bypassed device warning limit", err)
	}
	if logs.FilterMessage(reverseLateWarnMessage).FilterLevelExact(zap.DebugLevel).FilterField(zap.String("deviceId", id)).Len() != 1 {
		t.Fatal("per-frame Debug was lost when its WARN was suppressed")
	}
	rc.flushLateResponseWarnings(time.Now().Add(31 * time.Second))
	entries := lateWarns(logs, id)
	if len(entries) != 2 || entries[1].ContextMap()["newDiscards"] != uint64(1) || entries[1].ContextMap()["totalDiscards"] != uint64(2) {
		t.Fatal("replacement did not preserve pending counts", entries)
	}
	if online, err := driverbox.Shadow().IsOnline(id); err != nil || !online || replacement.closed.Load() {
		t.Fatal("warning changed device health", online, err)
	}
}

func testReverseLateWarningCollectorFlush(t *testing.T, logs *observer.ObservedLogs) {
	rc, s, _, id := recoveryFixture(t, &protocolLogTestConn{reader: recoveryTimeoutReader{}})
	base := time.Now()
	s.lateLog.discarded(modbusLog(), 1, 2, base)
	s.lateLog.discarded(modbusLog(), 3, 4, base)
	s.lateLog.mu.Lock()
	s.lateLog.lastWarn = base.Add(-31 * time.Second)
	s.lateLog.mu.Unlock()
	// No new frame is read. The actual collector must flush the pending tail.
	rc.devicePointGroups = map[string][]*pointGroup{
		id: {{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1, Duration: time.Hour, LatestTime: time.Now()}},
	}
	var err error
	rc.collectTask, err = rc.initCollectTask()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for len(lateWarns(logs, id)) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	rc.collectTask.Disable()
	entries := lateWarns(logs, id)
	if len(entries) != 2 || entries[1].ContextMap()["newDiscards"] != uint64(1) || entries[1].ContextMap()["totalDiscards"] != uint64(2) {
		t.Fatal("collector failed to flush the final suppressed event", entries)
	}
}
