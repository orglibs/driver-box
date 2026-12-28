package driverbox

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orglibs/driver-box/v2/internal/logger"
	"go.uber.org/zap"
)

func TestSubscribeLogPreservesLocalOutput(t *testing.T) {
	old := logger.Logger
	defer func() { logger.Logger = old }()
	path := filepath.Join(t.TempDir(), "driver.log")
	logger.InitLogger(path, "warn")
	child := Log().With(zap.String("connection", "link1"))
	child.Warn("before")
	sub := SubscribeLog()
	defer sub.Close()
	child.Info("filtered")
	child.Warn("during")
	sub.Close()
	child.Warn("after")
	got := <-sub.Entries()
	if !strings.HasPrefix(got, "[DRIVERBOX] ") || !strings.Contains(got, " | WARN | ") || !strings.Contains(got, "during") || !strings.Contains(got, "link1") {
		t.Fatal(got)
	}
	if _, ok := <-sub.Entries(); ok {
		t.Fatal("unexpected delivery")
	}
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), "[DRIVERBOX]") || strings.Contains(string(raw), "filtered") || !strings.Contains(string(raw), "before") || !strings.Contains(string(raw), "after") || !strings.Contains(string(raw), strings.TrimPrefix(got, "[DRIVERBOX] ")) {
		t.Fatalf("local output %s: %v", raw, err)
	}
}
