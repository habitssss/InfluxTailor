//go:build linux || darwin || freebsd

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
	"influxtailor/config"
)

func TestResumePositions(t *testing.T) {
	for _, kind := range []string{"lp", "gz", "tsm"} {
		t.Run(kind, func(t *testing.T) {
			d := t.TempDir()
			first := save(t, d+"/first.lp", "m v=0 1\r\n")
			var body, want strings.Builder
			want.WriteString("m v=0 1\n")
			for i := 2; i <= 11; i++ {
				fmt.Fprintf(&body, "# ignore\r\n\r\nm v=%d %d\r\n", i, i)
				fmt.Fprintf(&want, "m v=%d %d\n", i, i)
			}
			var path string
			switch kind {
			case "lp":
				path = save(t, d+"/second.lp", body.String())
			case "gz":
				path = multiGzip(t, d+"/second.lp.gz", body.String())
			case "tsm":
				path = d + "/000000001-000000001.tsm"
				file, e := os.Create(path)
				must(t, e)
				w, e := tsm1.NewTSMWriter(file)
				must(t, e)
				for _, start := range []int{2, 7} {
					var vals []tsm1.Value
					for i := start; i < start+5; i++ {
						vals = append(vals, tsm1.NewFloatValue(int64(i), float64(i)))
					}
					must(t, w.Write(tsm1.SeriesFieldKeyBytes("m", "v"), vals))
				}
				must(t, w.WriteIndex())
				must(t, w.Close())
			}
			var got strings.Builder
			var calls atomic.Int32
			var mu sync.Mutex
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				b, _ := io.ReadAll(r.Body)
				if calls.Add(1) == 4 {
					w.WriteHeader(503)
					return
				}
				mu.Lock()
				got.Write(b)
				mu.Unlock()
				w.WriteHeader(204)
			}))
			defer srv.Close()
			c := config.Config{DataPaths: []string{first, path}, ReadWorkers: 2, CheckpointPath: d + "/resume.json", HTTPURL: srv.URL, BatchSize: 2}
			_, e := run(t.Context(), c, true)
			must(t, e)
			if _, e = os.Stat(c.CheckpointPath); !os.IsNotExist(e) {
				t.Fatal(e)
			}
			s, e := run(t.Context(), c, false)
			if e == nil || s.accepted != 6 {
				t.Fatal(s, e)
			}
			s, e = run(t.Context(), c, false)
			must(t, e)
			if s.accepted != 5 || s.read != 5 || s.files != 1 {
				t.Fatal(s)
			}
			s, e = run(t.Context(), c, false)
			must(t, e)
			if s != (stats{}) {
				t.Fatal(s)
			}
			mu.Lock()
			defer mu.Unlock()
			if got.String() != want.String() {
				t.Fatal(got.String())
			}
		})
	}
}
func TestCheckpointRefusals(t *testing.T) {
	d := t.TempDir()
	c := config.Config{DataPath: save(t, d+"/in.lp", "m v=0 1\n"), CheckpointPath: d + "/resume.json", HTTPURL: "http://localhost:123", BatchSize: 1}
	cp, err := openCheckpoint(t.Context(), c)
	must(t, err)
	if _, err = openCheckpoint(t.Context(), c); err == nil {
		t.Fatal("lock ignored")
	}
	cp.lock.Close()
	original := read(t, c.CheckpointPath)
	if strings.Contains(original, c.HTTPURL) {
		t.Fatal("stored URL")
	}
	c.BatchSize++
	if _, err = openCheckpoint(t.Context(), c); err == nil {
		t.Fatal("configuration changed")
	}
	c.BatchSize--
	save(t, c.DataPath, "m v=99 1\n")
	if _, err = openCheckpoint(t.Context(), c); err == nil {
		t.Fatal("input changed")
	}
	save(t, c.CheckpointPath, "{}")
	if _, err = openCheckpoint(t.Context(), c); err == nil {
		t.Fatal("corrupt state")
	}
}
func TestWindowFailureDoesNotSkip(t *testing.T) {
	d := t.TempDir()
	var down atomic.Bool
	down.Store(true)
	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if down.Load() && strings.Contains(string(b), "x=3") {
			w.WriteHeader(429)
			return
		}
		if !down.Load() {
			count.Add(1)
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c := config.Config{HTTPURL: srv.URL, DataPath: save(t, d+"/in.lp", "m x=1 1\nm x=2 2\nm x=3 3\nm x=4 4\nm x=5 5\n"), WriteWorkers: 2, BatchSize: 1, CheckpointPath: d + "/cp.json"}
	if _, err := run(t.Context(), c, false); err == nil {
		t.Fatal("expected failure")
	}
	down.Store(false)
	s, err := run(t.Context(), c, false)
	must(t, err)
	if s.accepted != 3 || count.Load() != 3 {
		t.Fatal(s, count.Load())
	}
}
func TestRetryControl(t *testing.T) {
	for _, code := range []int{400, 401, 403, 404, 413, 422} {
		if _, ok := retryDelay(&writeFailure{code, ""}, 0); ok {
			t.Fatal(code)
		}
	}
	for _, code := range []int{408, 429, 500, 502, 503, 504} {
		if delay, ok := retryDelay(&writeFailure{code, "3"}, 0); !ok || delay != 3*time.Second {
			t.Fatal(code)
		}
	}
	if _, ok := retryDelay(&writeFailure{429, "61"}, 0); ok {
		t.Fatal("ignored embargo")
	}
	ctx, cancel := context.WithCancel(t.Context())
	_, err := retryPost(ctx, 3, func() error { cancel(); return &writeFailure{503, "30"} })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestAdaptiveBackoff(t *testing.T) {
	p := pacing{limit: 4, batch: 100}
	p.adjust(true, 4, 100)
	if p.limit != 2 || p.batch != 50 {
		t.Fatal(p)
	}
	for range 12 {
		p.adjust(false, 4, 100)
	}
	if p.limit != 4 || p.batch != 100 {
		t.Fatal(p)
	}
	var calls atomic.Int32
	var sizes []int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		sizes = append(sizes, strings.Count(string(b), "\n"))
		mu.Unlock()
		if calls.Add(1) == 1 {
			w.WriteHeader(429)
			return
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c := config.Config{HTTPURL: srv.URL, DataPath: save(t, t.TempDir()+"/in.lp", strings.Repeat("m v=1 1\n", 100)), WriteWorkers: 4, BatchSize: 8, MaxRetries: 1, Adaptive: true}
	s, e := run(t.Context(), c, false)
	must(t, e)
	mu.Lock()
	defer mu.Unlock()
	if s.accepted != 100 || sizes[0] != 4 || sizes[1] != 4 || sizes[2] != 2 {
		t.Fatal(s, sizes)
	}
}

func TestCheckpointSizeBoundary(t *testing.T) {
	// The previous batch is flushed from the next write, before appending its line.
	// A checkpoint at the new scanner position would silently lose that next line.
	d := t.TempDir()
	val := strings.Repeat("a", maxLine/2)
	c := config.Config{DataPath: save(t, d+"/input.lp", "m v=\""+val+"\" 1\nm v=\""+val+"\" 2\n"), BatchSize: 100, CheckpointPath: d + "/resume.json"}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		n := calls.Add(1)
		if n >= 2 && !strings.HasSuffix(string(b), " 2\n") {
			t.Error("wrong resumed row")
		}
		if n == 2 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c.HTTPURL = srv.URL
	s, e := run(t.Context(), c, false)
	if e == nil || s.accepted != 1 {
		t.Fatal(s, e)
	}
	s, e = run(t.Context(), c, false)
	must(t, e)
	if s.read != 1 || s.accepted != 1 || calls.Load() != 3 {
		t.Fatal(s, calls.Load())
	}
}

func TestRetryBudgetAndPermanentFailure(t *testing.T) {
	for _, tc := range []struct{ code, retries, want int }{{403, 5, 1}, {503, 0, 1}, {503, 2, 3}} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			io.Copy(io.Discard, r.Body)
			w.WriteHeader(tc.code)
		}))
		c := config.Config{DataPath: "examples/sample.lp", HTTPURL: srv.URL, BatchSize: 3, MaxRetries: tc.retries}
		s, e := run(t.Context(), c, false)
		srv.Close()
		if e == nil || s.accepted != 0 || int(calls.Load()) != tc.want {
			t.Fatal(s, e, calls.Load())
		}
	}
}
