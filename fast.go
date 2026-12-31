package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

// A tombstone file can contain overlapping or unordered inclusive ranges.
// Normalize a private copy so a block needs only one forward cursor.
func deletionRanges(r []tsm1.TimeRange) []tsm1.TimeRange {
	if len(r) < 2 {
		return r
	}
	r = slices.Clone(r)
	slices.SortFunc(r, func(a, b tsm1.TimeRange) int { return cmp.Compare(a.Min, b.Min) })
	out := r[:1]
	for _, next := range r[1:] {
		last := &out[len(out)-1]
		if next.Min <= last.Max {
			last.Max = max(last.Max, next.Max)
		} else {
			out = append(out, next)
		}
	}
	return out
}

// Typed TSM blocks share the same escaped series key and field. Validate the
// prefix once with InfluxDB's encoder and parser, then append typed values and
// checked timestamps without allocating a map or reparsing each point.
type typedBlock struct {
	floats tsdb.FloatArray
	ints   tsdb.IntegerArray
	uints  tsdb.UnsignedArray
	bools  tsdb.BooleanArray
	texts  tsdb.StringArray
	line   []byte
	prefix int
}

func (b *typedBlock) init(name string, tags models.Tags, field string, add map[string]string) error {
	if len(add) > 0 {
		m := tags.Map()
		maps.Copy(m, add)
		tags = models.NewTags(m)
	}
	p, err := models.NewPoint(name, tags, models.Fields{field: float64(0)}, time.Unix(0, 1))
	if err != nil {
		return err
	}
	line := p.AppendString(nil)
	if bytes.ContainsAny(line, "\r\n") {
		return errors.New("multiline series key")
	}
	if _, err = parseLine(line); err != nil {
		return err
	}
	b.prefix = len(line) - len("0 1")
	b.line = line[:b.prefix]
	return nil
}

func (b *typedBlock) export(ctx context.Context, data []byte, s *source, deleted []tsm1.TimeRange, outside bool) error {
	var times []int64
	var n int
	var err error
	kind := data[0]
	switch kind {
	case tsm1.BlockFloat64:
		err = tsm1.DecodeFloatArrayBlock(data, &b.floats)
		times, n = b.floats.Timestamps, len(b.floats.Values)
	case tsm1.BlockInteger:
		err = tsm1.DecodeIntegerArrayBlock(data, &b.ints)
		times, n = b.ints.Timestamps, len(b.ints.Values)
	case tsm1.BlockUnsigned:
		err = tsm1.DecodeUnsignedArrayBlock(data, &b.uints)
		times, n = b.uints.Timestamps, len(b.uints.Values)
	case tsm1.BlockString:
		clear(b.texts.Values)
		err = tsm1.DecodeStringArrayBlock(data, &b.texts)
		times, n = b.texts.Timestamps, len(b.texts.Values)
	case tsm1.BlockBoolean:
		err = tsm1.DecodeBooleanArrayBlock(data, &b.bools)
		times, n = b.bools.Timestamps, len(b.bools.Values)
	default:
		return errors.New("unsupported TSM block type")
	}
	if err != nil {
		return err
	}
	if len(times) != n {
		return errors.New("TSM timestamp/value count mismatch")
	}
	for i, ns := range times {
		if p := s.progress; p != nil {
			if p.current.File == p.start.File && p.current.Key == p.start.Key && p.current.Block == p.start.Block && i < p.start.Sample {
				continue
			}
			p.current.Sample = i + 1
		}
		if i%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if ns < models.MinNanoTime || ns > models.MaxNanoTime {
			return models.ErrTimeOutOfRange
		}
		if len(deleted) > 0 {
			for len(deleted) > 0 && deleted[0].Max < ns {
				deleted = deleted[1:]
			}
			if len(deleted) > 0 && deleted[0].Min <= ns {
				continue
			}
		}
		s.read++
		if outside || (s.cfg.Start != nil && time.Unix(0, ns).Before(*s.cfg.Start)) || (s.cfg.End != nil && !time.Unix(0, ns).Before(*s.cfg.End)) {
			s.filtered++
			continue
		}
		line := b.line[:b.prefix]
		switch kind {
		case tsm1.BlockFloat64:
			v := b.floats.Values[i]
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return errors.New("invalid TSM float")
			}
			line = strconv.AppendFloat(line, v, 'f', -1, 64)
		case tsm1.BlockInteger:
			line = append(strconv.AppendInt(line, b.ints.Values[i], 10), 'i')
		case tsm1.BlockUnsigned:
			line = append(strconv.AppendUint(line, b.uints.Values[i], 10), 'u')
		case tsm1.BlockString:
			v := b.texts.Values[i]
			if strings.ContainsAny(v, "\r\n") {
				return errors.New("multiline string field")
			}
			line = append(line, '"')
			line = append(line, models.EscapeStringField(v)...)
			line = append(line, '"')
		case tsm1.BlockBoolean:
			line = strconv.AppendBool(line, b.bools.Values[i])
		}
		b.line = strconv.AppendInt(append(line, ' '), ns, 10)
		if len(b.line) >= maxLine {
			return errors.New("oversized output")
		}
		s.prepared++
		if err := s.write(b.line); err != nil {
			return err
		}
	}
	return nil
}
