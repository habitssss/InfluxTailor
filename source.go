package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

const maxLine = 8 << 20

func extract(ctx context.Context, path string, send emit, s *stats) error {
	err := filepath.WalkDir(path, func(name string, d fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			if name == path {
				return errors.New("expected regular file or directory")
			}
			return nil
		}
		switch {
		case strings.HasSuffix(name, ".tsm"):
			e = readTSM(ctx, name, send)
		case name == path && (strings.HasSuffix(name, ".lp") || strings.HasSuffix(name, ".lp.gz")):
			e = readLP(ctx, name, send)
		default:
			return nil
		}
		if e != nil {
			return fmt.Errorf("%s: %w", name, e)
		}
		s.files++
		return nil
	})
	if err == nil && s.files == 0 {
		return errors.New("no input: expected .tsm files or a single .lp/.lp.gz file")
	}
	return err
}

func parseLine(b []byte) (models.Point, error) {
	ps, e := models.ParsePointsWithPrecision(b, time.Time{}, "n")
	if e != nil {
		return nil, e
	}
	if len(ps) != 1 || ps[0].Time().IsZero() {
		return nil, errors.New("expected one point with explicit nanosecond timestamp")
	}
	return ps[0], nil
}

func readLP(ctx context.Context, name string, send emit) error {
	f, e := os.Open(name)
	if e != nil {
		return e
	}
	defer f.Close()
	br := bufio.NewReader(f)
	var r io.Reader = br
	if magic, _ := br.Peek(2); bytes.Equal(magic, []byte{31, 139}) || strings.HasSuffix(name, ".gz") {
		gz, e := gzip.NewReader(br)
		if e != nil {
			return e
		}
		defer gz.Close()
		r = gz
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 65536), maxLine+2)
	for n := 1; sc.Scan(); n++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		b := bytes.TrimSpace(sc.Bytes())
		if len(b) == 0 || b[0] == '#' {
			continue
		}
		p, e := parseLine(b)
		if e == nil {
			e = send(p)
		}
		if e != nil {
			return fmt.Errorf("line %d: %w", n, e)
		}
	}
	return sc.Err()
}

func readTSM(ctx context.Context, name string, send emit) error {
	f, e := os.Open(name)
	if e != nil {
		return e
	}
	r, e := tsm1.NewTSMReader(f)
	if e != nil {
		f.Close()
		return e
	}
	defer r.Close()
	for i := range r.KeyCount() {
		key, _ := r.KeyAt(i)
		series, field := tsm1.SeriesAndFieldFromCompositeKey(key)
		if len(field) == 0 {
			return errors.New("missing TSM field")
		}
		measurement, tags := models.ParseKey(series)
		tombs := r.TombstoneRange(key)
		// Decode only one block at a time. Raw block access bypasses tombstone filtering.
		for _, entry := range r.Entries(key) {
			if e := ctx.Err(); e != nil {
				return e
			}
			sum, data, e := r.ReadBytes(&entry, nil)
			if e != nil {
				return e
			}
			if crc32.ChecksumIEEE(data) != sum {
				return fmt.Errorf("checksum mismatch at %d", entry.Offset)
			}
			values, e := tsm1.DecodeBlock(data, nil)
			if e != nil {
				return e
			}
		points:
			for _, v := range values {
				ns := v.UnixNano()
				for _, t := range tombs {
					if ns >= t.Min && ns <= t.Max {
						continue points
					}
				}
				p, e := models.NewPoint(measurement, tags, models.Fields{string(field): v.Value()}, time.Unix(0, ns))
				if e != nil {
					return e
				}
				if e = send(p); e != nil {
					return e
				}
			}
		}
	}
	return nil
}
