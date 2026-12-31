package main

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"influxtailor/config"
)

func TestWriteWorkers(t *testing.T) {
	for _, compress := range []bool{false, true} {
		var mu sync.Mutex
		var got []string
		var active, peak atomic.Int32
		gate := make(chan struct{})
		var once sync.Once
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := active.Add(1)
			defer active.Add(-1)
			for p := peak.Load(); p < n && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			if n == 3 {
				once.Do(func() { close(gate) })
			}
			select {
			case <-gate:
			case <-time.After(3 * time.Second):
				t.Error("requests did not overlap")
				return
			}
			if r.URL.Path != "/api/v3/write_lp" || r.URL.Query().Get("db") != "a+b" || r.URL.Query().Get("accept_partial") != "false" || r.Header.Get("Authorization") != "Bearer test" {
				t.Error("bad request")
			}
			var body io.Reader = r.Body
			if compress {
				gz, err := gzip.NewReader(body)
				if err != nil {
					t.Error(err)
					return
				}
				defer gz.Close()
				body = gz
			}
			b, err := io.ReadAll(body)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got = append(got, strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")...)
			mu.Unlock()
			w.WriteHeader(204)
		}))
		t.Setenv("TEST_AUTH", "Bearer test")
		var want []string
		for i := 1; i < 108; i++ {
			want = append(want, fmt.Sprintf("m x=1 %d", i))
		}
		c := config.Config{DataPath: save(t, t.TempDir()+"/test.lp", strings.Join(want, "\n")), Destination: &config.Destination{Type: "influxdb3", URL: srv.URL, Database: "a+b", AuthorizationEnv: "TEST_AUTH"}, WriteWorkers: 3, Compress: compress, BatchSize: 4}
		s, err := run(t.Context(), c, false)
		srv.Close()
		must(t, err)
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) || s.accepted != 107 || peak.Load() != 3 {
			t.Fatal(s, peak.Load(), len(got))
		}
	}
}

func TestWriteWorkerFailure(t *testing.T) {
	var requests atomic.Int32
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		switch requests.Add(1) {
		case 1:
			select {
			case <-gate:
			case <-time.After(3 * time.Second):
				t.Error("no second request")
			}
			w.WriteHeader(429)
		case 2:
			close(gate)
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("not canceled")
			}
		default:
			t.Error("unexpected batch")
		}
	}))
	defer srv.Close()
	c := config.Config{DataPath: "examples/sample.lp", HTTPURL: srv.URL, WriteWorkers: 2, BatchSize: 1}
	s, e := run(t.Context(), c, false)
	if e == nil || !strings.Contains(e.Error(), "429") || s.accepted != 0 || requests.Load() != 2 {
		t.Fatal(s, e)
	}
}

func TestDestinationGuards(t *testing.T) {
	for _, tc := range []struct {
		kind, line string
		allow, ok  bool
	}{
		{"victoriametrics", "m x=1,y=true 1000000", false, false},
		{"victoriametrics", `m x="a" 1000000`, false, false},
		{"victoriametrics", "m x=9007199254740992u 1000000", false, false},
		{"victoriametrics", "m x=-9007199254740992i 1000000", false, false},
		{"victoriametrics", "m x=1i 1000001", false, false},
		{"victoriametrics", "m x=1i 1000001", true, true},
		{"victoriametrics", "m x=1i 1000000", false, true},
		{"questdb", "m x=1 1001", false, false},
		{"questdb", "m x=1 1000", false, true},
		{"questdb", "m x=1u 1000", true, false},
		{"influxdb1", "m x=1u 1", false, false},
	} {
		d := config.Destination{Type: tc.kind, URL: "http://127.0.0.1", AllowPrecisionLoss: tc.allow}
		if tc.kind == "influxdb1" {
			d.Database = "db"
		}
		c := config.Config{Destination: &d, DataPath: save(t, t.TempDir()+"/in.lp", tc.line), BatchSize: 1}
		_, err := run(t.Context(), c, true)
		if (err == nil) != tc.ok {
			t.Error(tc, err)
		}
	}
}

func BenchmarkWriteWorkers(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(204)
	}))
	defer srv.Close()
	path := save(b, b.TempDir()+"/test.lp", strings.Repeat("m,region=test x=1 1710000000000000000\n", 64000))
	for _, w := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprint(w), func(b *testing.B) {
			c := config.Config{DataPath: path, HTTPURL: srv.URL, WriteWorkers: w, BatchSize: 1000}
			for range b.N {
				s, err := run(b.Context(), c, false)
				must(b, err)
				if s.accepted != 64000 {
					b.Fatal(s)
				}
			}
			b.ReportMetric(float64(b.N)*64000/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
