package main

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

func TestParallelExport(t *testing.T) {
	c := job(t)
	c.DataPath = filepath.Join(t.TempDir(), "000000001-000000001.tsm")
	f, err := os.Create(c.DataPath)
	must(t, err)
	w, err := tsm1.NewTSMWriter(f)
	must(t, err)
	var want strings.Builder
	// Two keys reuse worker buffers. The last key produces an oversize chunk
	// after a normal chunk, forcing a serial restart at exactly that boundary.
	for _, name := range []string{"a", "b", "c"} {
		key := tsm1.SeriesFieldKeyBytes(name, "x")
		ns := int64(0)
		for i := range 67 {
			n := 10
			if name == "c" && i >= chunkBlocks && i < chunkBlocks*2 {
				n = 1000
			}
			block := make([]tsm1.Value, n)
			for j := range block {
				ns++
				block[j] = tsm1.NewIntegerValue(ns, -ns)
				fmt.Fprintf(&want, "%s x=%di %d\n", name, -ns, ns)
			}
			must(t, w.Write(key, block))
		}
	}
	must(t, w.WriteIndex())
	must(t, w.Close())
	// Use a long tag so just the dense chunk exceeds the memory cap.
	c.AddTags = map[string]string{"site": strings.Repeat("X", 180)}
	expected := strings.ReplaceAll(want.String(), " x=", ",site="+c.AddTags["site"]+" x=")
	s, err := run(t.Context(), c, false)
	must(t, err)
	if read(t, c.OutputPath) != expected || s.prepared != int64(strings.Count(expected, "\n")) || s.prepared != s.read {
		t.Fatal("parallel order, count or fallback mismatch", s)
	}
	// Damage a later block, not the first chunk. No partial file may be published.
	f, err = os.Open(c.DataPath)
	must(t, err)
	r, err := tsm1.NewTSMReader(f)
	must(t, err)
	key, _ := r.KeyAt(1)
	offset := r.Entries(key)[55].Offset
	must(t, r.Close())
	input := []byte(read(t, c.DataPath))
	input[offset] ^= 1
	save(t, c.DataPath, string(input))
	c.Overwrite = true
	_, err = run(t.Context(), c, false)
	if err == nil || !strings.Contains(err.Error(), "checksum") || read(t, c.OutputPath) != expected {
		t.Fatal("failed to protect output", err)
	}
}

func TestMergedRanges(t *testing.T) {
	in := []tsm1.TimeRange{{Min: 9, Max: 10}, {Min: 2, Max: 3}, {Min: 1, Max: 7}, {Min: 6, Max: 8}, {Min: 9, Max: 15}}
	got := deletionRanges(in)
	if in[0].Min != 9 || !slices.Equal(got, []tsm1.TimeRange{{Min: 1, Max: 8}, {Min: 9, Max: 15}}) {
		t.Fatal(got, in)
	}
}

func TestCachedLP(t *testing.T) {
	c := job(t)
	c.Start = new(time.Unix(0, 2))
	c.End = new(time.Unix(0, 7))
	c.Measurements = []string{"cpu"}
	c.AddTags = map[string]string{"b": "x y"}
	c.DataPath = save(t, t.TempDir()+"/series.lp", `cpu,a=1,b=2 val=10 1
cpu,a=1,b=2 val=2i,on=false 2
cpu,a=1,b=2 val=3u,on=true 3
other y=0 4
cpu val=-0.75 5
cpu val="fallback" 6
cpu val=5 7
`)
	s, err := run(t.Context(), c, false)
	must(t, err)
	if s.read != 7 || s.filtered != 3 || read(t, c.OutputPath) != `cpu,a=1,b=x\ y val=2i,on=false 2
cpu,a=1,b=x\ y val=3u,on=true 3
cpu,b=x\ y val=-0.75 5
cpu,b=x\ y val="fallback" 6
` {
		t.Fatal(s, read(t, c.OutputPath))
	}
}

func TestFluxTagChanges(t *testing.T) {
	const csv = `#datatype,string,long,dateTime:RFC3339,string,string,long,string
#default,_result,,,,,,a
,result,table,_time,_measurement,_field,_value,room
,,0,2024-03-09T16:00:00Z,m,x,1,
,,0,2024-03-09T16:00:01Z,m,x,2,a
,,1,2024-03-09T16:00:02Z,m,x,3,b
,,2,2024-03-09T16:00:03Z,m,x,4,
`
	var rooms []string
	must(t, readFlux(strings.NewReader(csv), func(p models.Point) error { rooms = append(rooms, p.Tags().GetString("room")); return nil }))
	if strings.Join(rooms, "") != "aaba" {
		t.Fatal(rooms)
	}
}

func TestHTTPBatchReuse(t *testing.T) {
	var got strings.Builder
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		defer gz.Close()
		if _, err := io.Copy(&got, gz); err != nil {
			t.Error(err)
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	var want strings.Builder
	for i := 1; i <= 127; i++ {
		fmt.Fprintf(&want, "m v=%di %d\n", i, i)
	}
	c := job(t)
	c.DataPath = save(t, t.TempDir()+"/in.lp", want.String())
	c.OutputPath = ""
	c.HTTPURL = srv.URL
	c.Compress = true
	c.BatchSize = 5
	s, err := run(t.Context(), c, false)
	must(t, err)
	mu.Lock()
	defer mu.Unlock()
	if s.accepted != 127 || got.String() != want.String() {
		t.Fatal("compressed batch mismatch", s)
	}
}
