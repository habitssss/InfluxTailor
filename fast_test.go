package main

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

func FuzzSimpleLP(f *testing.F) {
	for _, line := range []string{"weather,room=A temp=23.5 1710000000000000001", "m f=-1 1", "m f=1.2.3 1", "m f=- 123", "m a=9 9223372036854775807", "m a=3 0001", "m,t=v f=0 2", "x a=1i 1", "m,a=b,b=c x=3i,z=true,y=9u 10", "m z=false,b=-0.1 10"} {
		f.Add([]byte(line))
	}
	f.Fuzz(func(t *testing.T, line []byte) {
		var c lpCache
		s := source{stats: &stats{}, write: func([]byte) error { return nil }}
		if ok, _ := c.process(line, &s); !ok {
			return
		}
		p, err := parseLine(bytes.Clone(line))
		must(t, err)
		if !bytes.Equal(p.AppendString(nil), line) {
			t.Fatalf("fast-path mismatch: %q becomes %q", line, p.String())
		}
	})
}

func TestMixedLP(t *testing.T) {
	c := job(t)
	c.DataPath = save(t, t.TempDir()+"/input.lp", "# ignored\r\n  m,a=b v=-3.5 42  \r\nm,z=1,a=2 v=1i 0043\nm v=\"x\" 44\n")
	s, err := run(t.Context(), c, false)
	must(t, err)
	if got := read(t, c.OutputPath); got != "m,a=b v=-3.5 42\nm,a=2,z=1 v=1i 43\nm v=\"x\" 44\n" || s.prepared != 3 {
		t.Fatal(got, s)
	}
}

func TestTSMFastAndReference(t *testing.T) {
	c := job(t)
	dir := t.TempDir()
	c.DataPath = filepath.Join(dir, "000000001-000000001.tsm")
	file, err := os.Create(c.DataPath)
	must(t, err)
	w, err := tsm1.NewTSMWriter(file)
	must(t, err)
	inputs := []struct {
		field  string
		values []any
	}{
		{"a bool", []any{true, false}}, {"b,float", []any{0.125, -123.5}}, {"c=int", []any{int64(math.MinInt64), int64(math.MaxInt64)}}, {"d", []any{`a"b`, "hello"}}, {"e", []any{uint64(0), uint64(math.MaxUint64)}},
	}
	for _, in := range inputs {
		key := tsm1.SeriesFieldKeyBytes(`plant,room=A\ B`, in.field)
		for _, start := range []int64{-10, 0, 10} {
			must(t, w.Write(key, []tsm1.Value{tsm1.NewValue(start, in.values[0]), tsm1.NewValue(start+1, in.values[1])}))
		}
	}
	must(t, w.WriteIndex())
	must(t, w.Close())
	c.Start = new(time.Unix(0, -9))
	c.End = new(time.Unix(0, 10))
	c.AddTags = map[string]string{"site": "NY C"}
	c.Measurements = []string{"plant"}
	s, err := run(t.Context(), c, false)
	must(t, err)
	got := read(t, c.OutputPath)
	if s.read != 30 || s.prepared != 15 || s.filtered != 15 || !strings.Contains(got, "18446744073709551615u") {
		t.Fatal(s, got)
	}
	// An identity script forces full point construction and general LP encoding.
	c.Script = save(t, dir+"/id.js", "function transform(p){return p}")
	c.OutputPath = job(t).OutputPath
	ref, err := run(t.Context(), c, false)
	must(t, err)
	if want := read(t, c.OutputPath); ref != s || got != want {
		t.Fatalf("got %s; want %s", got, want)
	}
	c.Measurements = []string{"none"}
	c.Script = ""
	c.Overwrite = true
	s, err = run(t.Context(), c, false)
	must(t, err)
	if s.filtered != 30 || s.prepared != 0 || read(t, c.OutputPath) != "" {
		t.Fatal(s)
	}
	// Even a completely filtered block must pass its CRC check.
	data := []byte(read(t, c.DataPath))
	data[10] ^= 1
	save(t, c.DataPath, string(data))
	_, err = run(t.Context(), c, false)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal(err)
	}
}
