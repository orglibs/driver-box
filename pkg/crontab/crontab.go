package crontab

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
)

var instance *crontab
var once = &sync.Once{}

type Crontab interface {
	Clear()
	// AddFunc s please refer to time.ParseDuration
	AddFunc(s string, f func()) (*Future, error)
}

// ParseDurationOrDefault parses a duration string, returning fallback when value is empty.
// It rejects invalid and non-positive durations before they can create an invalid ticker.
func ParseDurationOrDefault(value string, fallback time.Duration) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse duration %q: %w", value, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("duration %q must be greater than zero", value)
	}
	return d, nil
}

func Instance() Crontab {
	once.Do(func() {
		instance = &crontab{
			c: cron.New(cron.WithSeconds()),
		}
		instance.c.Start()
	})
	return instance
}

type Future struct {
	owner *crontab
	//外部传入的定时任务函数
	function func()
	//定时器
	ticker *time.Ticker
	done   chan struct{}
	cronId cron.EntryID
	//是否启用
	enable atomic.Bool
}
type crontab struct {
	mu      sync.Mutex
	futures []*Future
	c       *cron.Cron
}

func (c *crontab) Clear() {
	c.mu.Lock()
	old := c.futures
	c.futures = nil
	c.mu.Unlock()
	for _, f := range old {
		f.Disable()
	}
}

func (c *crontab) AddFunc(s string, f func()) (*Future, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, err := time.ParseDuration(s)
	if err == nil {
		function := &Future{owner: c,
			function: f,
			ticker:   time.NewTicker(d),
			done:     make(chan struct{}),
		}
		function.enable.Store(true)
		c.futures = append(c.futures, function)
		go function.run()
		return function, nil
	}
	//尝试按照crontab格式添加
	cronId, err := c.c.AddFunc(s, f)
	if err != nil {
		return &Future{}, err
	}
	function := &Future{owner: c,
		function: f,
		cronId:   cronId,
	}
	function.enable.Store(true)
	c.futures = append(c.futures, function)
	return function, nil
}

func (f *Future) run() {
	defer f.ticker.Stop()
	for {
		select {
		case <-f.done:
			return
		case <-f.ticker.C:
			if !f.enable.Load() {
				return
			}
			f.function()
		}
	}
}
func (f *Future) Disable() {
	if !f.enable.Swap(false) {
		return
	}
	if c := f.owner; c != nil {
		c.mu.Lock()
		for i, item := range c.futures {
			if item == f {
				last := len(c.futures) - 1
				c.futures[i] = c.futures[last]
				c.futures[last] = nil
				c.futures = c.futures[:last]
				break
			}
		}
		c.mu.Unlock()
	}
	if f.done != nil {
		close(f.done)
	}
	if f.ticker != nil {
		f.ticker.Stop()
	}
	if f.cronId != 0 && f.owner != nil {
		f.owner.c.Remove(f.cronId)
	}
}
