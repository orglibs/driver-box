package internal

import (
	"strings"
	"testing"

	"github.com/orglibs/driver-box/v2/driverbox"
	dlt "github.com/orglibs/driver-box/v2/plugins/dlt645/internal/core"
)

func TestDLT645LogSubscription(t *testing.T) {
	provider := dlt.NewClientProvider()
	sub := driverbox.SubscribeLog()
	defer sub.Close()
	provider.Debug("disabled")
	provider.LogMode(true)
	provider.Debug("sending [% x]", []byte{1, 2})
	provider.Error("frame failure")
	provider.LogMode(false)
	provider.Error("disabled")
	sub.Close()
	for _, want := range []string{"[D]: sending [01 02]", "[E]: frame failure"} {
		got := <-sub.Entries()
		if !strings.HasPrefix(got, "[DLT645] ") || !strings.Contains(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	if _, ok := <-sub.Entries(); ok {
		t.Fatal("disabled log leaked")
	}
}
