package driverbox_test

import (
	"testing"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/testutil/exporttest"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

type reloadPlugin struct {
	plugin.Plugin
	destroying  chan struct{}
	updated     chan struct{}
	initialized chan config.DeviceConfig
}

func (p *reloadPlugin) Destroy() error {
	close(p.destroying)
	<-p.updated
	return nil
}

func (p *reloadPlugin) Initialize(cfg config.DeviceConfig) { p.initialized <- cfg }

func TestReloadPluginUsesConfigPublishedWhileDestroyWaits(t *testing.T) {
	p := &reloadPlugin{destroying: make(chan struct{}), updated: make(chan struct{}), initialized: make(chan config.DeviceConfig)}
	exporttest.Run(t, "reload", p, func(_ *exporttest.Recorder) {
		driverbox.EnablePlugin("reload", p)
		go driverbox.ReloadPlugin("reload")
		<-p.destroying
		err := driverbox.CoreCache().AddConnection("reload", "new", "updated")
		close(p.updated)
		cfg := <-p.initialized
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Connections["new"] != "updated" {
			t.Fatal("reload used stale config")
		}
	})
}
