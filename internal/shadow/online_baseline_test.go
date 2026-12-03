package shadow

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/internal/logger"
	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	// Shadow is also tested without starting the complete driver-box runtime.
	logger.Logger = zap.NewNop()
	os.Exit(m.Run())
}

// No sample has arrived yet: connecting must not invent a sample timestamp,
// but the next periodic TTL check must still keep the new connection online.
func TestOnlineBeforeFirstSample(t *testing.T) {
	d := newDevice("fresh", "model", time.Hour)
	if !d.setOnline(true) {
		t.Fatal("first online transition was lost")
	}
	if old, online := d.refreshStatus(); !old || !online {
		t.Fatal("TTL check immediately marked a newly connected device offline")
	}
	for i := 0; i < 3; i++ {
		if d.maybeOffline() {
			t.Fatal("failures marked a new connection offline before 60 seconds")
		}
	}
	if !d.getUpdatedAt().IsZero() || len(d.toPublic().Points) != 0 {
		t.Fatal("online notification invented a sample")
	}
}

func TestReconnectKeepsRealSampleTime(t *testing.T) {
	d := newDevice("reconnect", "model", time.Hour)
	d.setPointValue("power", 54)
	d.setOnline(true)
	d.setOnline(false)
	stale := time.Now().Add(-48 * time.Hour)
	d.mutex.Lock()
	d.updatedAt = stale
	d.points["power"].UpdatedAt = stale
	d.disconnectTimes = 7
	d.mutex.Unlock()
	d.setOnline(true)
	if old, online := d.refreshStatus(); !old || !online {
		t.Fatal("old sample timestamp immediately expired the new connection")
	}
	if snapshot := d.toPublic(); snapshot.DisconnectTimes != 0 || !snapshot.UpdatedAt.Equal(stale) || !snapshot.Points["power"].UpdatedAt.Equal(stale) {
		t.Fatal("reconnect must reset failures without refreshing real samples", snapshot)
	}
	if _, valid := d.getPointValue("power"); valid {
		t.Fatal("reconnecting must not make an expired point readable")
	}
	for i := 0; i < 3; i++ {
		if d.maybeOffline() {
			t.Fatal("old failure history shortened the new connection's grace period")
		}
	}
}

func TestShadowCheckOfflineAfterBinding(t *testing.T) {
	ds := &deviceShadow{devices: make(map[string]*device), mutex: &sync.RWMutex{}}
	ds.AddDevice("fresh", "model")
	if err := ds.SetOnline("fresh"); err != nil {
		t.Fatal(err)
	}
	ds.checkOffline()
	if online, err := ds.IsOnline("fresh"); err != nil || !online {
		t.Fatal("periodic check undid successful device binding", online, err)
	}
	if err := ds.SetDevicePoint("fresh", "power", 54); err != nil {
		t.Fatal(err)
	}
	ds.checkOffline()
	snapshot, ok := ds.GetDevice("fresh")
	if !ok || !snapshot.Online || snapshot.UpdatedAt.IsZero() || snapshot.Points["power"].Value != 54 {
		t.Fatal("first actual collection did not preserve the online state", snapshot)
	}
	if err := ds.SetOffline("fresh"); err != nil {
		t.Fatal(err)
	}
	if online, err := ds.IsOnline("fresh"); err != nil || online {
		t.Fatal("explicit disconnect must take effect immediately", online, err)
	}
}

func TestShadowNewConnectionWhileStillOnline(t *testing.T) {
	const id = "replaced"
	ds := &deviceShadow{devices: make(map[string]*device), mutex: &sync.RWMutex{}}
	ds.AddDevice(id, "model")
	if err := ds.SetDevicePoint(id, "power", 54); err != nil {
		t.Fatal(err)
	}
	stale := time.Now().Add(-48 * time.Hour)
	d := ds.devices[id]
	d.mutex.Lock()
	d.onlineSince = stale
	d.updatedAt = stale
	d.points["power"].UpdatedAt = stale
	d.disconnectTimes = 2
	d.mutex.Unlock()

	if err := ds.SetOnlineForNewConnection(id); err != nil {
		t.Fatal(err)
	}
	ds.checkOffline()
	state, ok := ds.GetDevice(id)
	if !ok || !state.Online || state.DisconnectTimes != 0 {
		t.Fatalf("replacement inherited the previous connection's health: %+v", state)
	}
	if !state.UpdatedAt.Equal(stale) || !state.Points["power"].UpdatedAt.Equal(stale) {
		t.Fatalf("replacement changed the previous sample: %+v", state)
	}
	if _, valid := d.getPointValue("power"); valid {
		t.Fatal("replacement made an expired point readable")
	}
	for i := 0; i < 3; i++ {
		if d.maybeOffline() {
			t.Fatal("replacement went offline before the new failure window elapsed")
		}
	}
}

func TestOnlineBaselineStillExpires(t *testing.T) {
	t.Run("TTL-without-first-sample", func(t *testing.T) {
		d := newDevice("fresh", "model", time.Hour)
		d.setOnline(true)
		d.mutex.Lock()
		d.onlineSince = time.Now().Add(-2 * time.Hour)
		d.mutex.Unlock()
		if old, online := d.refreshStatus(); !old || online {
			t.Fatal("no-sample connection failed to expire at the configured TTL")
		}
	})
	t.Run("failure-window-and-count", func(t *testing.T) {
		d := newDevice("failures", "model", time.Hour)
		d.setOnline(true)
		d.mutex.Lock()
		d.onlineSince = time.Now().Add(-61 * time.Second)
		d.mutex.Unlock()
		for i := 0; i < 2; i++ {
			if d.maybeOffline() {
				t.Fatal("went offline before three failures")
			}
		}
		if !d.maybeOffline() || d.getOnline() {
			t.Fatal("did not go offline after 60 seconds and three failures")
		}
	})
	t.Run("repeated-online-does-not-refresh", func(t *testing.T) {
		d := newDevice("repeat", "model", time.Hour)
		d.setOnline(true)
		old := time.Now().Add(-2 * time.Hour)
		d.mutex.Lock()
		d.onlineSince = old
		d.disconnectTimes = 2
		d.mutex.Unlock()
		if d.setOnline(true) {
			t.Fatal("duplicate online notification changed state")
		}
		if d.toPublic().DisconnectTimes != 2 {
			t.Fatal("duplicate online notification erased consecutive failures")
		}
		if _, online := d.refreshStatus(); online {
			t.Fatal("duplicate online notification prevented TTL expiry")
		}
	})
	t.Run("latest-real-sample-wins", func(t *testing.T) {
		d := newDevice("sample", "model", time.Hour)
		d.setOnline(true)
		d.mutex.Lock()
		d.onlineSince = time.Now().Add(-2 * time.Hour)
		d.disconnectTimes = 2
		d.mutex.Unlock()
		d.setPointValue("power", 54)
		if _, online := d.refreshStatus(); !online || d.maybeOffline() {
			t.Fatal("successful sample did not refresh offline checks")
		}
		public := d.toPublic()
		if public.DisconnectTimes != 1 || public.UpdatedAt.IsZero() || !public.UpdatedAt.Equal(public.Points["power"].UpdatedAt) {
			t.Fatal("sample must reset failures and retain its actual timestamp", public)
		}
	})
}

func TestOnlineBaselineConcurrentAccess(t *testing.T) {
	d := newDevice("concurrent", "model", time.Hour)
	var workers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; i < 100; i++ {
				d.setOnline(true)
				d.setPointValue("power", i)
				d.refreshStatus()
				d.maybeOffline()
				d.toPublic()
				d.setOnline(false)
			}
		}()
	}
	workers.Wait()
}
