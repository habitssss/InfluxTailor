package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"testing"

	"github.com/influxdata/influxdb/models"
)

// Two rounds in device order: every prefix misses, even on the second round.
func cardinalityLine(buf []byte, device, row int, tagged bool) []byte {
	buf = append(buf[:0], "cpu,device="...)
	buf = strconv.AppendInt(buf, int64(device), 10)
	if tagged {
		buf = append(buf, ",region=west,site=lab,zone=a"...)
	} else {
		buf = append(buf, ",region=east,zone=a"...)
	}
	buf = append(buf, " load=1.5,ok=true "...)
	buf = strconv.AppendInt(buf, 1700000000000000000+int64(row), 10)
	return append(buf, '\n')
}

func BenchmarkCardinality(b *testing.B) {
	for _, n := range []int{10000, 100000, 1000000} {
		for _, tagged := range []bool{false, true} {
			b.Run(fmt.Sprintf("N%d/tags=%t", n, tagged), func(b *testing.B) {
				b.StopTimer()
				c := job(b)
				c.Overwrite = true
				c.DataPath = b.TempDir() + "/in.lp"
				if tagged {
					c.AddTags = map[string]string{"region": "west", "site": "lab"}
				}
				f, err := os.Create(c.DataPath)
				must(b, err)
				w := bufio.NewWriter(f)
				var buf []byte
				rows := n * 2
				for i := range rows {
					buf = cardinalityLine(buf, i%n, i, false)
					_, err = w.Write(buf)
					must(b, err)
				}
				must(b, w.Flush())
				must(b, f.Close())
				b.ReportAllocs()
				b.ResetTimer()
				b.StartTimer()
				for range b.N {
					s, err := run(b.Context(), c, false)
					must(b, err)
					if s != (stats{files: 1, read: int64(rows), prepared: int64(rows)}) {
						b.Fatal(s)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
				out, err := os.Open(c.OutputPath)
				must(b, err)
				defer out.Close()
				r := bufio.NewReader(out)
				for i := range rows {
					buf = cardinalityLine(buf, i%n, i, tagged)
					line, err := r.ReadSlice('\n')
					must(b, err)
					if !bytes.Equal(line, buf) {
						b.Fatalf("row %d got %q want %q", i, line, buf)
					}
				}
				if _, err := r.ReadByte(); err != io.EOF {
					b.Fatal("unexpected trailing data", err)
				}
			})
		}
	}
}

func TestInterleavedTagMerge(t *testing.T) {
	const lines = "m,b=1,c=2,z=7 v=1 1\nm,b=2,c=3,z=9 v=2 2\nm,b=1,c=2,z=7 v=3 3\nm,b=1,c=2,z=7 v=4 4\nm v=5 5\n"
	c := job(t)
	c.DataPath = save(t, t.TempDir()+"/input.lp", lines)
	c.AddTags = map[string]string{"a": "a b", "c": "a,b", "d": "x=y", "z": "8"}
	_, err := run(t.Context(), c, false)
	must(t, err)
	want := `m,a=a\ b,b=1,c=a\,b,d=x\=y,z=8 v=1 1
m,a=a\ b,b=2,c=a\,b,d=x\=y,z=8 v=2 2
m,a=a\ b,b=1,c=a\,b,d=x\=y,z=8 v=3 3
m,a=a\ b,b=1,c=a\,b,d=x\=y,z=8 v=4 4
m,a=a\ b,c=a\,b,d=x\=y,z=8 v=5 5
`
	if got := read(t, c.OutputPath); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func FuzzLPTagMerge(f *testing.F) {
	for _, seed := range []string{"m v=1 1", "m,a=a,b=b,c=c x=3i,z=true,y=9u 10", "cpu,device=sensor-12,zone=old load=1.5 1700000000000000000"} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, line []byte) {
		var c lpCache
		var got []byte
		s := source{stats: &stats{}, write: func(b []byte) error { got = bytes.Clone(b); return nil }}
		s.cfg.AddTags = map[string]string{"b": "a b", "site": "test,1", "zone": "new"}
		if ok, _ := c.process(line, &s); !ok {
			return
		}
		p, err := parseLine(bytes.Clone(line))
		must(t, err)
		tags := p.Tags().Map()
		maps.Copy(tags, s.cfg.AddTags)
		p.SetTags(models.NewTags(tags))
		if !bytes.Equal(p.AppendString(nil), got) {
			t.Fatalf("merge %q: got %q want %q", line, got, p.String())
		}
	})
}
