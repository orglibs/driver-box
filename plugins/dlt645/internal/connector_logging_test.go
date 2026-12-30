package internal

import (
	"errors"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestDLT645OpenRetryAndReadLogWindow(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	log := zap.New(core)
	c := &connector{}
	start := time.Unix(3000, 0)

	// Open retry throttling and recovery
	c.logOpenRetry(log, "serial-1", nil, start)
	if logs.Len() != 0 {
		t.Fatalf("healthy start must stay quiet: %v", logs.All())
	}
	c.logOpenRetry(log, "serial-1", errors.New("no such device"), start)
	c.logOpenRetry(log, "serial-1", errors.New("no such device"), start.Add(29*time.Second))
	if logs.Len() != 1 || logs.All()[0].Level != zap.WarnLevel || logs.All()[0].Message != "retry dlt645 port open" {
		t.Fatalf("unexpected open retry logs: %v", logs.All())
	}
	c.logOpenRetry(log, "serial-1", errors.New("no such device"), start.Add(30*time.Second))
	if logs.Len() != 2 {
		t.Fatalf("expected summary at 30s, got %d", logs.Len())
	}
	summary := logs.All()[1].ContextMap()
	if summary["totalFailures"] != uint64(3) || summary["newFailures"] != uint64(2) || summary["failureDuration"] != 30*time.Second {
		t.Fatalf("unexpected open summary: %#v", summary)
	}
	c.logOpenRetry(log, "serial-1", errors.New("permission denied"), start.Add(31*time.Second))
	if logs.Len() != 3 {
		t.Fatalf("changed open error not logged immediately: %d", logs.Len())
	}
	c.logOpenRetry(log, "serial-1", nil, start.Add(32*time.Second))
	c.logOpenRetry(log, "serial-1", nil, start.Add(33*time.Second))
	recovered := logs.FilterMessage("dlt645 port recovered").All()
	if len(recovered) != 1 || recovered[0].Level != zap.InfoLevel || recovered[0].ContextMap()["totalFailures"] != uint64(4) {
		t.Fatalf("unexpected port recovery logs: %v", recovered)
	}

	// Read error compact fields, throttling and recovery
	logs.TakeAll()
	group := &pointGroup{SlaveId: "000000000001", DataMaker: "02010100", Points: []*Point{{DeviceId: "meter-1"}}}
	c.logReadResult(log, "serial-1", group, errors.New("timeout"), start)
	c.logReadResult(log, "serial-1", group, errors.New("timeout"), start.Add(29*time.Second))
	if logs.Len() != 1 || logs.All()[0].Level != zap.ErrorLevel || logs.All()[0].Message != "dlt645 read error" {
		t.Fatalf("unexpected read logs: %v", logs.All())
	}
	ctx := logs.All()[0].ContextMap()
	for _, forbidden := range []string{"connection", "group"} {
		if _, exists := ctx[forbidden]; exists {
			t.Fatalf("verbose field %s should not be logged: %#v", forbidden, ctx)
		}
	}
	if ctx["slaveId"] != "000000000001" || ctx["dataMaker"] != "02010100" || ctx["pointCount"] != int64(1) {
		t.Fatalf("unexpected compact read fields: %#v", ctx)
	}
	c.logReadResult(log, "serial-1", group, errors.New("timeout"), start.Add(30*time.Second))
	if logs.Len() != 2 || logs.All()[1].ContextMap()["totalFailures"] != uint64(3) || logs.All()[1].ContextMap()["newFailures"] != uint64(2) {
		t.Fatalf("unexpected read summary: %v", logs.All())
	}
	c.logReadResult(log, "serial-1", group, nil, start.Add(31*time.Second))
	if len(c.readFailures) != 0 || logs.FilterMessage("dlt645 read recovered").Len() != 1 {
		t.Fatalf("unexpected read recovery: %v", logs.All())
	}
}

func TestDLT645NoReadPointWarnedOnce(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	prev := logger.Logger
	logger.Logger = zap.New(core)
	t.Cleanup(func() { logger.Logger = prev })

	conf := &ConnectionConfig{BaseConnection: plugin.BaseConnection{ConnectionKey: "serial-1"}}
	c := &connector{
		config:  conf,
		devices: map[string]*slaveDevice{"000000000001": {address: "000000000001"}},
	}
	for i := 0; i < 3; i++ {
		c.collectOnce(conf)
	}
	warns := logs.FilterMessage("device has none read point").All()
	if len(warns) != 1 {
		t.Fatalf("expected 1 warning, got %d: %v", len(warns), logs.All())
	}
}
