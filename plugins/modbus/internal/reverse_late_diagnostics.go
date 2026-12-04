package internal

import (
	"sync"
	"time"

	"go.uber.org/zap"
)

const reverseLateWarnInterval = 30 * time.Second

const reverseLateWarnMessage = "modbus reverse late response discarded"

// One counter per configured device, shared by replacement sessions. The
// current session's protocol/health state remains independent of these counts.
type reverseLateDiagnostics struct {
	mu            sync.Mutex
	connectionKey string
	deviceID      string
	total         uint64
	pending       uint64
	lastWarn      time.Time
	lastDiscard   time.Time
	expiredTxnID  uint16
	currentTxnID  uint16
}

func (d *reverseLateDiagnostics) discarded(log *zap.Logger, expiredTxnID, currentTxnID uint16, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.total++
	d.pending++
	d.lastDiscard = now
	d.expiredTxnID, d.currentTxnID = expiredTxnID, currentTxnID
	if d.lastWarn.IsZero() || now.Sub(d.lastWarn) >= reverseLateWarnInterval {
		d.warn(log, now)
	}
}

func (d *reverseLateDiagnostics) flush(log *zap.Logger, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pending > 0 && now.Sub(d.lastWarn) >= reverseLateWarnInterval {
		d.warn(log, now)
	}
}

// mu must be held. action describes what happened to the discarded frames;
// a summary does not claim that their requests are still waiting right now.
func (d *reverseLateDiagnostics) warn(log *zap.Logger, now time.Time) {
	log.Warn(reverseLateWarnMessage,
		zap.String("connectionKey", d.connectionKey), zap.String("deviceId", d.deviceID),
		zap.String("action", "discard-and-continue-waiting"),
		zap.Bool("summary", !d.lastWarn.IsZero()),
		zap.Uint64("newDiscards", d.pending), zap.Uint64("totalDiscards", d.total),
		zap.Uint16("expiredTxnID", d.expiredTxnID), zap.Uint16("currentTxnID", d.currentTxnID),
		zap.Duration("lastDiscardAge", now.Sub(d.lastDiscard)))
	d.pending = 0
	d.lastWarn = now
}

// Use the existing collection scan to flush a suppressed tail, even if no
// further late frame arrives. No extra timer/goroutine and no empty summaries.
func (rc *reverseConnector) flushLateResponseWarnings(now time.Time) {
	rc.mutex.RLock()
	logs := make([]*reverseLateDiagnostics, 0, len(rc.lateLogs))
	for _, diagnostics := range rc.lateLogs {
		logs = append(logs, diagnostics)
	}
	rc.mutex.RUnlock()
	for _, diagnostics := range logs {
		diagnostics.flush(modbusLog(), now)
	}
}
