package main

import (
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
	"influxtailor/config"
)

func must(t testing.TB, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func save(t testing.TB, path, data string) string {
	t.Helper()
	must(t, os.WriteFile(path, []byte(data), 0600))
	return path
}
func read(t testing.TB, path string) string {
	t.Helper()
	b, e := os.ReadFile(path)
	must(t, e)
	return string(b)
}
func job(t testing.TB) config.Config {
	return config.Config{DataPath: "examples/sample.lp", OutputPath: filepath.Join(t.TempDir(), "out.lp")}
}
func TestDemo(t *testing.T) {
	c, e := config.LoadConfig("examples/demo.yml")
	must(t, e)
	c.OutputPath = job(t).OutputPath
	s, e := run(t.Context(), *c, false)
	must(t, e)
	if s.read != 3 || s.prepared != 2 || s.filtered != 1 {
		t.Fatal(s)
	}
	got := read(t, c.OutputPath)
	want := "weather,region=Shanghai,room=A temp_f=74.3 1710000000000000001\npower,region=Shanghai,room=A active=true,count=9007199254740993i,label=\"a b\" 1710000000000000003\n"
	if got != want {
		t.Fatalf("got %q", got)
	}
}
func TestTSM(t *testing.T) {
	c := job(t)
	c.DataPath = t.TempDir()
	path := filepath.Join(c.DataPath, "000000001-000000001.tsm")
	f, e := os.Create(path)
	must(t, e)
	w, e := tsm1.NewTSMWriter(f)
	must(t, e)
	key := tsm1.SeriesFieldKeyBytes(`weather,room=A\ B`, "x y")
	must(t, w.Write(key, []tsm1.Value{tsm1.NewValue(1, int64(9)), tsm1.NewValue(2, int64(10))}))
	must(t, w.Write(key, []tsm1.Value{tsm1.NewValue(3, int64(11))}))
	must(t, w.WriteIndex())
	must(t, w.Close())
	f, e = os.Open(path)
	must(t, e)
	r, e := tsm1.NewTSMReader(f)
	must(t, e)
	must(t, r.DeleteRange([][]byte{key}, 2, 2))
	must(t, r.Close())
	s, e := run(t.Context(), c, false)
	must(t, e)
	got := read(t, c.OutputPath)
	if s.read != 2 || got != "weather,room=A\\ B x\\ y=9i 1\nweather,room=A\\ B x\\ y=11i 3\n" {
		t.Fatal(s, got)
	}
	b := []byte(read(t, path))
	b[10] ^= 1
	save(t, path, string(b))
	c.Overwrite = true
	_, e = run(t.Context(), c, false)
	if e == nil || !strings.Contains(e.Error(), "checksum") || read(t, c.OutputPath) != got {
		t.Fatal(e)
	}
}
func TestGzipAndTypes(t *testing.T) {
	c := job(t)
	c.Compress = true
	c.Script = save(t, t.TempDir()+"/id.js", "function transform(p){return p}")
	input := `foo a=18446744073709551615u,b=-9007199254740993i,c=5,d="a\"b",e=false 1710000000000000001` + "\n"
	c.DataPath = save(t, t.TempDir()+"/in.lp", input)
	_, e := run(t.Context(), c, false)
	must(t, e)
	c.DataPath = c.OutputPath
	c.OutputPath = job(t).OutputPath
	c.Compress = false
	_, e = run(t.Context(), c, false)
	must(t, e)
	if got := read(t, c.OutputPath); got != input {
		t.Fatal(got)
	}
}
func TestWasm(t *testing.T) {
	c := job(t)
	c.Script = "examples/wasm/filter.wasm"
	s, e := run(t.Context(), c, false)
	must(t, e)
	if s.filtered != 1 || strings.Contains(read(t, c.OutputPath), "power") {
		t.Fatal(s)
	}
}
func TestRangeAndDryRun(t *testing.T) {
	c := job(t)
	a := time.Unix(0, 1710000000000000002)
	c.Start = &a
	c.End = new(a.Add(1))
	c.Measurements = []string{"weather"}
	s, e := run(t.Context(), c, true)
	must(t, e)
	if _, e = os.Stat(c.OutputPath); !errors.Is(e, os.ErrNotExist) || s.prepared != 1 {
		t.Fatal(e, s)
	}
}
func TestNoClobber(t *testing.T) {
	c := job(t)
	save(t, c.OutputPath, "old")
	if _, e := run(t.Context(), c, false); e == nil {
		t.Fatal("overwrote existing output")
	}
	c.Overwrite = true
	for _, data := range []string{"m v=1 1\ninvalid\n", "m v=2\n"} {
		c.DataPath = save(t, t.TempDir()+"/bad.lp", data)
		if _, e := run(t.Context(), c, false); e == nil || read(t, c.OutputPath) != "old" {
			t.Fatal(e)
		}
	}
	files, e := os.ReadDir(filepath.Dir(c.OutputPath))
	must(t, e)
	if len(files) != 1 {
		t.Fatal(files)
	}
}
func TestScriptErrors(t *testing.T) {
	for _, src := range []string{"function transform(p){while(true){}}", "function transform(p){throw Error('fail')}", "function transform(p){p.tags.x=1;return p}", "not_a_function"} {
		c := job(t)
		c.Script = save(t, t.TempDir()+"/bad.js", src)
		if _, e := run(t.Context(), c, false); e == nil {
			t.Fatal(src)
		}
	}
}
func TestHTTP(t *testing.T) {
	t.Setenv("IT_AUTH", "Token mock")
	calls := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Token mock" || r.Header.Get("Content-Encoding") != "gzip" {
			t.Error("headers")
		}
		gz, e := gzip.NewReader(r.Body)
		if e != nil {
			t.Error(e)
			return
		}
		defer gz.Close()
		b, e := io.ReadAll(gz)
		if e != nil {
			t.Error(e)
		}
		calls <- string(b)
		if strings.Contains(string(b), "power") {
			w.WriteHeader(429)
		} else {
			w.WriteHeader(204)
		}
	}))
	defer srv.Close()
	c := config.Config{HTTPURL: srv.URL, AuthEnv: "IT_AUTH", BatchSize: 2, Compress: true, DataPath: "examples/sample.lp"}
	s, e := run(t.Context(), c, false)
	if e == nil || !strings.Contains(e.Error(), "429") || s.accepted != 2 || len(calls) != 2 || <-calls+<-calls != read(t, c.DataPath) {
		t.Fatal(s, e)
	}
}
func TestConfig(t *testing.T) {
	for _, extra := range []string{"bad_key: true", "http_url: http://localhost", "start: 2025-01-01\nend: 2024-01-01", "---\nfoo: bar"} {
		if _, e := config.LoadConfig(save(t, t.TempDir()+"/config.yml", "data_path: in.lp\noutput_path: out.lp\n"+extra)); e == nil {
			t.Fatal(extra)
		}
	}
}
func BenchmarkPipeline(b *testing.B) {
	c := job(b)
	c.DataPath = save(b, b.TempDir()+"/bench.lp", strings.Repeat("weather,room=A temp=23.5 1710000000000000001\n", 10000))
	c.Overwrite = true
	for b.Loop() {
		s, e := run(b.Context(), c, false)
		if e != nil || s.prepared != 10000 {
			b.Fatal(s, e)
		}
	}
}
