package crontab

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
)

func TestCrontab_AddFunc(t *testing.T) {
	cron := Instance()
	future, err := cron.AddFunc("3s", func() {
		fmt.Println("3s")
	})

	cron.AddFunc("2s", func() {
		fmt.Println("2s")
	})

	if err != nil {
		t.Error(err)
		return
	}
	time.Sleep(10 * time.Second)
	fmt.Println("disable cron")
	future.Disable()
	time.Sleep(5 * time.Second)
	fmt.Println("finish cron")
}

func TestCrontab_DisableRemovesReferenceAndConcurrent(t *testing.T) {
	c := &crontab{c: cron.New(cron.WithSeconds())}
	c.c.Start()
	defer c.c.Stop()

	// Ticker entry
	tf, err := c.AddFunc("50ms", func() {})
	if err != nil {
		t.Fatalf("add ticker failed: %v", err)
	}
	// Cron entry
	cf, err := c.AddFunc("*/5 * * * * *", func() {})
	if err != nil {
		t.Fatalf("add cron failed: %v", err)
	}

	c.mu.Lock()
	if got := len(c.futures); got != 2 {
		c.mu.Unlock()
		t.Fatalf("expected 2 futures, got %d", got)
	}
	c.mu.Unlock()

	tf.Disable()
	tf.Disable() // duplicate disable must not panic
	cf.Disable()
	cf.Disable()
	(&Future{}).Disable() // zero-value Future must not panic

	c.mu.Lock()
	if got := len(c.futures); got != 0 {
		c.mu.Unlock()
		t.Fatalf("expected 0 futures after disable, got %d", got)
	}
	c.mu.Unlock()

	// Concurrent AddFunc / Disable / Clear
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				spec := "10ms"
				if (id+j)%2 == 1 {
					spec = "*/5 * * * * *"
				}
				f, err := c.AddFunc(spec, func() {})
				if err != nil {
					t.Errorf("AddFunc(%s) failed: %v", spec, err)
					return
				}
				if j%3 == 0 {
					c.Clear()
				} else {
					f.Disable()
				}
			}
		}(i)
	}
	wg.Wait()
	c.Clear()

	c.mu.Lock()
	remaining := len(c.futures)
	c.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 futures after clear, got %d", remaining)
	}
}
