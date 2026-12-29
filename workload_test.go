package main

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

// Exercise paths not covered by the single-field historical benchmarks.
func BenchmarkWorkload(b *testing.B) {
	const rows = 50000
	const epoch = 1710000000000000000
	dir := b.TempDir()
	var simple, multi, stringsLP, deleted, js, tagged, flux strings.Builder
	flux.WriteString("#datatype,string,long,dateTime:RFC3339,double,string,string,string\n,result,table,_time,_value,_measurement,_field,room\n")
	for i := range rows {
		ns := epoch + int64(i)
		v := i % 40
		fmt.Fprintf(&simple, "weather,room=A temp=%d %d\n", v, ns)
		fmt.Fprintf(&multi, "weather,room=%d,site=west temp=%d,count=%di,active=true %d\n", i%20, v, i, ns)
		fmt.Fprintf(&stringsLP, "weather,room=A state=\"state %d\" %d\n", i%3, ns)
		if i < 10000 || i >= 20000 {
			fmt.Fprintf(&deleted, "weather,room=A temp=%d %d\n", v, ns)
		}
		fmt.Fprintf(&tagged, "weather,room=A,site=west temp=%d %d\n", v, ns)
		if i < 5000 {
			fmt.Fprintf(&js, "weather,room=A temp_f=%v %d\n", float64(v*18+320)/10, ns)
		}
		fmt.Fprintf(&flux, ",,0,%s,%d,weather,temp,A\n", time.Unix(0, ns).UTC().Format(time.RFC3339Nano), v)
	}
	lp := save(b, dir+"/sensor.lp", simple.String())
	multiPath := save(b, dir+"/multi.lp", multi.String())
	scriptPath := save(b, dir+"/small.lp", strings.Join(strings.Split(simple.String(), "\n")[:5000], "\n")+"\n")
	makeTSM := func(text bool) string {
		path := filepath.Join(b.TempDir(), "000000001-000000001.tsm")
		f, err := os.Create(path)
		must(b, err)
		w, err := tsm1.NewTSMWriter(f)
		must(b, err)
		field := "temp"
		if text {
			field = "state"
		}
		key := tsm1.SeriesFieldKeyBytes("weather,room=A", field)
		block := make([]tsm1.Value, 1000)
		for start := 0; start < rows; start += len(block) {
			for j := range block {
				i := start + j
				ns := epoch + int64(i)
				if text {
					block[j] = tsm1.NewStringValue(ns, fmt.Sprintf("state %d", i%3))
				} else {
					block[j] = tsm1.NewFloatValue(ns, float64(i%40))
				}
			}
			must(b, w.Write(key, block))
		}
		must(b, w.WriteIndex())
		must(b, w.Close())
		if !text {
			f, err = os.Open(path)
			must(b, err)
			r, err := tsm1.NewTSMReader(f)
			must(b, err)
			must(b, r.DeleteRange([][]byte{key}, epoch+10000, epoch+19999))
			must(b, r.Close())
		}
		return path
	}
	texts, tombs := makeTSM(true), makeTSM(false)
	for _, name := range []string{"MultiLP", "AddTags", "StringTSM", "Tombstones", "GzipFile", "GzipHTTP", "JavaScript", "WASM", "Flux"} {
		b.Run(name, func(b *testing.B) {
			c := job(b)
			c.DataPath = lp
			c.Overwrite = true
			want := simple.String()
			var target *httptest.Server
			switch name {
			case "MultiLP":
				c.DataPath = multiPath
				want = multi.String()
			case "AddTags":
				c.AddTags = map[string]string{"site": "west"}
				want = tagged.String()
			case "StringTSM":
				c.DataPath = texts
				want = stringsLP.String()
			case "Tombstones":
				c.DataPath = tombs
				want = deleted.String()
			case "GzipFile":
				c.Compress = true
			case "GzipHTTP":
				target = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, err := io.Copy(io.Discard, r.Body)
					if err != nil {
						b.Error(err)
					}
					w.WriteHeader(204)
				}))
				defer target.Close()
				c.HTTPURL = target.URL
				c.OutputPath = ""
				c.BatchSize = 500
				c.Compress = true
			case "JavaScript":
				c.DataPath = scriptPath
				c.Script = "examples/clean.js"
				want = js.String()
			case "WASM":
				c.DataPath = scriptPath
				c.Script = "examples/wasm/filter.wasm"
				want = read(b, scriptPath)
			case "Flux":
				for b.Loop() {
					n := 0
					err := readFlux(strings.NewReader(flux.String()), func(p models.Point) error { n++; return nil })
					if err != nil || n != rows {
						b.Fatal(n, err)
					}
				}
				return
			}
			count := int64(strings.Count(want, "\n"))
			for b.Loop() {
				s, err := run(b.Context(), c, false)
				if err != nil || s.prepared != count || target != nil && s.accepted != count {
					b.Fatal(err, s)
				}
			}
			if target != nil {
				return
			}
			got, err := os.ReadFile(c.OutputPath)
			must(b, err)
			if c.Compress {
				gz, err := gzip.NewReader(bytes.NewReader(got))
				must(b, err)
				got, err = io.ReadAll(gz)
				must(b, err)
				must(b, gz.Close())
			}
			if string(got) != want {
				b.Fatalf("mismatch: %q vs %q", got[:min(80, len(got))], want[:min(80, len(want))])
			}
		})
	}
}
