package main

import (
	"context"
	"fmt"
	"net/http/httptrace"
	"os"
	"runtime"
	"sync/atomic"
	"time"
)

// Opt-in: aggregate counts only, never endpoints, headers or input values.
func traceRuntime(ctx context.Context) (context.Context, func()) {
	var connections, reuses atomic.Int64
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		if info.Reused {
			reuses.Add(1)
		} else {
			connections.Add(1)
		}
	}})
	start := time.Now()
	report := func() {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		fmt.Fprintf(os.Stderr, "runtime elapsed_s=%d heap_bytes=%d gc=%d gc_pause_ns=%d goroutines=%d new_conn=%d reused_conn=%d\n", int(time.Since(start).Seconds()), m.HeapAlloc, m.NumGC, m.PauseTotalNs, runtime.NumGoroutine(), connections.Load(), reuses.Load())
	}
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-quit:
				report()
				return
			case <-t.C:
				report()
			}
		}
	}()
	return ctx, func() { close(quit); <-done }
}
