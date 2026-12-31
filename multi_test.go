package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

func multiGzip(t testing.TB, name, data string) string {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write([]byte(data))
	must(t, err)
	must(t, w.Close())
	return save(t, name, buf.String())
}

func TestMultiOrder(t *testing.T) {
	dir := t.TempDir()
	save(t, dir+"/ignored.lp", "broken\n")
	for i := 5; i >= 2; i-- {
		f, err := os.Create(fmt.Sprintf("%s/%09d-000000001.tsm", dir, i))
		must(t, err)
		w, err := tsm1.NewTSMWriter(f)
		must(t, err)
		must(t, w.Write(tsm1.SeriesFieldKeyBytes("m", "v"), []tsm1.Value{tsm1.NewFloatValue(int64(i), 1)}))
		must(t, w.WriteIndex())
		must(t, w.Close())
	}
	c := job(t)
	c.DataPath = ""
	c.Overwrite = true
	c.DataPaths = []string{multiGzip(t, t.TempDir()+"/z.lp.gz", "x v=1 9\nm v=1 8\n"), dir, save(t, t.TempDir()+"/a.lp", "m v=1 1\n")}
	c.Measurements = []string{"m"}
	js := save(t, t.TempDir()+"/count.js", `var n=0; function transform(p){p.fields.v=++n; return p}`)
	for _, script := range []string{"", js} {
		c.Script = script
		var want strings.Builder
		for i, ns := range []int{8, 2, 3, 4, 5, 1} {
			v := 1
			if script != "" {
				v = i + 1
			}
			fmt.Fprintf(&want, "m v=%d %d\n", v, ns)
		}
		for _, n := range []int{0, 1, 2, 3, 4, 8} {
			c.ReadWorkers = n
			s, err := run(t.Context(), c, false)
			must(t, err)
			if got := read(t, c.OutputPath); got != want.String() || s != (stats{files: 6, read: 7, filtered: 1, prepared: 6}) {
				t.Fatalf("workers=%d script=%q %+v got %q want %q", n, script, s, got, want.String())
			}
		}
	}
}

func TestMultiDuplicate(t *testing.T) {
	dir := t.TempDir()
	path := save(t, dir+"/input.tsm", "not TSM")
	alias := t.TempDir() + "/alias.tsm"
	must(t, os.Link(path, alias))
	for _, other := range []string{path, alias, dir} {
		c := job(t)
		c.DataPath = ""
		c.DataPaths = []string{dir, other}
		c.ReadWorkers = 2
		s, err := run(t.Context(), c, true)
		if err == nil || !strings.Contains(err.Error(), "duplicate") || s != (stats{}) {
			t.Fatal(s, err)
		}
	}
}

func TestMultiAbort(t *testing.T) {
	c := job(t)
	c.DataPath = ""
	c.ReadWorkers = 8
	bad := save(t, t.TempDir()+"/bad.lp.gz", "bad")
	c.DataPaths = []string{save(t, t.TempDir()+"/first.lp", "m v=1 1\nm v=2 2\n"), bad}
	for range 9 {
		c.DataPaths = append(c.DataPaths, multiGzip(t, t.TempDir()+"/large.lp.gz", strings.Repeat("m v=1 1\n", 50000)))
	}
	s, err := run(t.Context(), c, false)
	if err == nil || !strings.Contains(err.Error(), bad) || s.files != 1 || s.read != 2 {
		t.Fatal(s, err)
	}
	if _, err = os.Stat(c.OutputPath); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for range 10 {
		ctx, cancel := context.WithCancel(t.Context())
		src := source{cfg: c, stats: &stats{}, write: func([]byte) error { cancel(); return nil }}
		err := src.extract(ctx)
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

func multiCardinality(t testing.TB, rows int, gz bool) ([]string, string) {
	dir := t.TempDir()
	var paths []string
	var want strings.Builder
	for i := range 8 {
		var data strings.Builder
		for j := range rows {
			n := i*rows + j
			fmt.Fprintf(&data, "cpu,device=%d,region=west load=1.5 %d\n", n, 1700000000000000000+n)
		}
		name := fmt.Sprintf("%s/%d.lp", dir, 7-i)
		if gz {
			paths = append(paths, multiGzip(t, name+".gz", data.String()))
		} else {
			paths = append(paths, save(t, name, data.String()))
		}
		want.WriteString(data.String())
	}
	return paths, want.String()
}

func TestMultiCardinality(t *testing.T) {
	c := job(t)
	c.DataPath = ""
	c.Overwrite = true
	const rows = 5000
	for _, gz := range []bool{false, true} {
		paths, want := multiCardinality(t, rows, gz)
		c.DataPaths = paths
		for _, n := range []int{1, 2, 4, 8} {
			c.ReadWorkers = n
			s, err := run(t.Context(), c, false)
			must(t, err)
			if s != (stats{files: 8, read: 8 * rows, prepared: 8 * rows}) || read(t, c.OutputPath) != want {
				t.Fatalf("gzip=%t workers=%d %+v", gz, n, s)
			}
		}
	}
}

func BenchmarkMultiCardinality(b *testing.B) {
	const rows = 25000
	for _, gz := range []bool{false, true} {
		paths, want := multiCardinality(b, rows, gz)
		for _, n := range []int{1, 2, 4, 8} {
			b.Run(fmt.Sprintf("gzip=%t/workers=%d", gz, n), func(b *testing.B) {
				c := job(b)
				c.DataPath = ""
				c.DataPaths = paths
				c.ReadWorkers = n
				c.Overwrite = true
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					s, err := run(b.Context(), c, false)
					must(b, err)
					if s != (stats{files: 8, read: 8 * rows, prepared: 8 * rows}) {
						b.Fatal(s)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(8*rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
				if read(b, c.OutputPath) != want {
					b.Fatal("unexpected output")
				}
			})
		}
	}
}

func TestMultiOverwriteAlias(t *testing.T) {
	c := job(t)
	last := save(t, t.TempDir()+"/last.lp", "m v=1 1\n")
	c.DataPaths = []string{c.DataPath, last}
	c.DataPath = ""
	c.Overwrite = true
	must(t, os.Link(last, c.OutputPath))
	if _, err := run(t.Context(), c, false); err == nil || !strings.Contains(err.Error(), "overwrite input") {
		t.Fatal(err)
	}
	if got := read(t, c.OutputPath); got != "m v=1 1\n" {
		t.Fatal(got)
	}
}
