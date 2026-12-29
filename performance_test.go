package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

// One week sampled every second. Fixture generation is outside the timed loop.
func BenchmarkExport(b *testing.B) {
	const seconds = 7 * 24 * 60 * 60
	const epoch = 1710000000000000000
	dir := b.TempDir()
	path := filepath.Join(dir, "000000001-000000001.tsm")
	f, err := os.Create(path)
	must(b, err)
	w, err := tsm1.NewTSMWriter(f)
	must(b, err)
	key := tsm1.SeriesFieldKeyBytes("weather,room=A", "temp")
	var lp strings.Builder
	var block []tsm1.Value
	for i := range seconds {
		ns := epoch + int64(i)*1e9
		v := float64((i*7919)%4000) / 100
		fmt.Fprintf(&lp, "weather,room=A temp=%v %d\n", v, ns)
		block = append(block, tsm1.NewFloatValue(ns, v))
		if len(block) == 1000 || i == seconds-1 {
			must(b, w.Write(key, block))
			block = block[:0]
		}
	}
	must(b, w.WriteIndex())
	must(b, w.Close())
	input := save(b, filepath.Join(dir, "week.lp"), lp.String())
	for _, name := range []string{"LP", "TSM", "TSMHour"} {
		b.Run(name, func(b *testing.B) {
			c := job(b)
			c.Overwrite = true
			c.DataPath = path
			want := int64(seconds)
			if name == "LP" {
				c.DataPath = input
			}
			if name == "TSMHour" {
				c.Start = new(time.Unix(0, epoch).Add(72 * time.Hour))
				c.End = new(c.Start.Add(time.Hour))
				want = 3600
			}
			for b.Loop() {
				s, err := run(b.Context(), c, false)
				must(b, err)
				if s.read != seconds || s.prepared != want || s.filtered != seconds-want {
					b.Fatal(s)
				}
			}
			got := read(b, c.OutputPath)
			expected := lp.String()
			if name == "TSMHour" {
				lines := strings.Split(expected, "\n")
				expected = strings.Join(lines[72*3600:73*3600], "\n") + "\n"
			}
			if got != expected {
				b.Fatalf("unexpected %s output (%d bytes, expected %d)", name, len(got), len(expected))
			}
		})
	}
}

// Same one-hour query on a higher-frequency sensor. Keep only the expected
// hour in memory and compare every output byte after timing.
func BenchmarkTSMHour10Hz(b *testing.B) {
	const samples = 7 * 24 * 3600 * 10
	const first = 72 * 3600 * 10
	const last = first + 3600*10
	const epoch = 1710000000000000000
	c := job(b)
	c.Overwrite = true
	c.DataPath = filepath.Join(b.TempDir(), "000000001-000000001.tsm")
	c.Start = new(time.Unix(0, epoch).Add(72 * time.Hour))
	c.End = new(c.Start.Add(time.Hour))
	f, err := os.Create(c.DataPath)
	must(b, err)
	w, err := tsm1.NewTSMWriter(f)
	must(b, err)
	key := tsm1.SeriesFieldKeyBytes("weather,room=A", "temp")
	var expected strings.Builder
	block := make([]tsm1.Value, 0, 1000)
	for i := range samples {
		ns := epoch + int64(i)*1e8
		v := float64((i*7919)%4000) / 100
		if first <= i && i < last {
			fmt.Fprintf(&expected, "weather,room=A temp=%v %d\n", v, ns)
		}
		block = append(block, tsm1.NewFloatValue(ns, v))
		if len(block) == cap(block) {
			must(b, w.Write(key, block))
			block = block[:0]
		}
	}
	must(b, w.WriteIndex())
	must(b, w.Close())
	for b.Loop() {
		s, err := run(b.Context(), c, false)
		must(b, err)
		if s.read != samples || s.prepared != last-first || s.filtered != samples-(last-first) {
			b.Fatal(s)
		}
	}
	if read(b, c.OutputPath) != expected.String() {
		b.Fatal("hour output mismatch")
	}
}
