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
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
	"influxtailor/config"
)

const maxLine = 8 << 20

type source struct {
	cfg    config.Config
	chunks []exportChunk
	send   emit
	bulk   func([]byte) error
	write  func([]byte) error // sink consumes the bytes before returning
	*stats
}

func (s *source) extract(ctx context.Context) error {
	path := s.cfg.DataPath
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
			e = s.readTSM(ctx, name)
		case name == path && (strings.HasSuffix(name, ".lp") || strings.HasSuffix(name, ".lp.gz")):
			e = s.readLP(ctx, name)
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

func (s *source) readLP(ctx context.Context, name string) error {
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
	var lp lpCache
	for n := 1; sc.Scan(); n++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		b := bytes.TrimSpace(sc.Bytes())
		if len(b) == 0 || b[0] == '#' {
			continue
		}
		handled := false
		if s.cfg.Script == "" {
			handled, e = lp.process(b, s)
		}
		if !handled {
			var p models.Point
			p, e = parseLine(b)
			if e == nil {
				e = s.send(p)
			}
		}
		if e != nil {
			return fmt.Errorf("line %d: %w", n, e)
		}
	}
	return sc.Err()
}

func (s *source) readTSM(ctx context.Context, name string) error {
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
	var batch typedBlock
	var entries []tsm1.IndexEntry
	for i := range r.KeyCount() {
		key, kind := r.KeyAt(i)
		series, field := tsm1.SeriesAndFieldFromCompositeKey(key)
		if len(field) == 0 {
			return errors.New("missing TSM field")
		}
		measurement, tags := models.ParseKey(series)
		tombs := deletionRanges(r.TombstoneRange(key))
		skipSeries := len(s.cfg.Measurements) > 0 && !slices.Contains(s.cfg.Measurements, measurement)
		batch.line = nil
		fast := s.cfg.Script == ""
		blocks := r.ReadEntries(key, &entries)
		if len(blocks) >= 64 && fast && !skipSeries && s.bulk != nil && len(tombs) == 0 &&
			kind != tsm1.BlockString && s.cfg.Start == nil && s.cfg.End == nil {
			if err := batch.init(measurement, tags, string(field), s.cfg.AddTags); err != nil {
				return err
			}
			done, err := s.parallelSeries(ctx, r, blocks, batch.line)
			if err != nil {
				return err
			}
			blocks = blocks[done:]
		}
		for j := range blocks {
			entry := &blocks[j]
			if e := ctx.Err(); e != nil {
				return e
			}
			data, e := readBlock(r, entry)
			if e != nil {
				return e
			}
			// The maximum timestamp is inclusive, but the job's upper bound is exclusive.
			outside := skipSeries ||
				(s.cfg.Start != nil && time.Unix(0, entry.MaxTime).Before(*s.cfg.Start)) ||
				(s.cfg.End != nil && !time.Unix(0, entry.MinTime).Before(*s.cfg.End))
			deleted := tombs
			if len(deleted) > 0 && deleted[0].Max < entry.MinTime {
				// The normalized ranges have monotonically increasing endpoints.
				first := sort.Search(len(deleted), func(i int) bool { return deleted[i].Max >= entry.MinTime })
				deleted = deleted[first:]
			}
			if len(deleted) > 0 && deleted[0].Min > entry.MaxTime {
				deleted = nil
			}
			if outside && len(deleted) == 0 {
				count, err := tsm1.BlockCount(data)
				if err != nil {
					return err
				}
				if count <= 0 {
					return errors.New("invalid TSM timestamp count")
				}
				s.read += int64(count)
				s.filtered += int64(count)
				continue
			}
			if fast {
				if batch.line == nil {
					if err := batch.init(measurement, tags, string(field), s.cfg.AddTags); err != nil {
						return err
					}
				}
				if err := batch.export(ctx, data, s, deleted, outside); err != nil {
					return err
				}
				continue
			}
			values, e := tsm1.DecodeBlock(data, nil)
			if e != nil {
				return e
			}
		points:
			for _, v := range values {
				ns := v.UnixNano()
				for _, t := range deleted {
					if ns >= t.Min && ns <= t.Max {
						continue points
					}
				}
				p, e := models.NewPoint(measurement, tags, models.Fields{string(field): v.Value()}, time.Unix(0, ns))
				if e != nil {
					return e
				}
				if e = s.send(p); e != nil {
					return e
				}
			}
		}
	}
	return nil
}

func readBlock(r *tsm1.TSMReader, entry *tsm1.IndexEntry) ([]byte, error) {
	sum, data, err := r.ReadBytes(entry, nil)
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(data) != sum {
		return nil, fmt.Errorf("checksum mismatch at %d", entry.Offset)
	}
	if len(data) < 2 {
		return nil, errors.New("short TSM block")
	}
	return data, nil
}
