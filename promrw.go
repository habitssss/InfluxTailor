package main

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"unicode/utf8"

	"github.com/golang/snappy"
	"github.com/influxdata/influxdb/models"
	"google.golang.org/protobuf/encoding/protowire"
	"influxtailor/config"
)

var promName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func promValue(it models.FieldIterator) (float64, error) {
	const maxExact = 1<<53 - 1
	switch it.Type() {
	case models.Float:
		if v, e := it.FloatValue(); e == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			return v, nil
		}
	case models.Integer:
		if v, e := it.IntegerValue(); e == nil && v >= -maxExact && v <= maxExact {
			return float64(v), nil
		}
	case models.Unsigned:
		if v, e := it.UnsignedValue(); e == nil && v <= maxExact {
			return float64(v), nil
		}
	}
	return 0, fmt.Errorf("field %q requires a finite float or integer in safe float64 range", it.FieldKey())
}

func promMessage(dst []byte, field protowire.Number, msg []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, field, protowire.BytesType), msg)
}

// TimeSeries.labels = 1; Label.name = 1, Label.value = 2.
func promLabels(p models.Point) (before, after []byte, err error) {
	tags := p.Tags()
	slices.SortFunc(tags, func(a, b models.Tag) int { return bytes.Compare(a.Key, b.Key) })
	for i, t := range tags {
		if !promName.Match(t.Key) || bytes.HasPrefix(t.Key, []byte("__")) || len(t.Value) == 0 || !utf8.Valid(t.Value) || i > 0 && bytes.Equal(tags[i-1].Key, t.Key) {
			return nil, nil, fmt.Errorf("invalid or reserved label %q or invalid value", t.Key)
		}
		label := promMessage(promMessage(nil, 1, t.Key), 2, t.Value)
		if string(t.Key) < "__name__" {
			before = promMessage(before, 1, label)
		} else {
			after = promMessage(after, 1, label)
		}
	}
	return before, after, nil
}

type promSeries struct {
	wire        []byte
	last        int64
	measurement string
}

type promBatch struct {
	byLabels map[string]*promSeries
	ordered  []*promSeries
	size     int
}

func (b *promBatch) add(p models.Point, allowLoss bool) error {
	if !allowLoss && p.UnixNano()%1e6 != 0 {
		return errors.New("sub-millisecond timestamp; align times or explicitly set destination.allow_precision_loss")
	}
	ms := p.Time().UnixMilli()
	measurement := string(p.Name())
	if !promName.MatchString(measurement) {
		return fmt.Errorf("invalid measurement %q", measurement)
	}
	before, after, err := promLabels(p)
	if err != nil {
		return err
	}
	it := p.FieldIterator()
	for it.Next() {
		if !promName.Match(it.FieldKey()) {
			return fmt.Errorf("invalid field name %q", it.FieldKey())
		}
		v, err := promValue(it)
		if err != nil {
			return err
		}
		metric := measurement + "_" + string(it.FieldKey())
		name := promMessage(promMessage(nil, 1, []byte("__name__")), 2, []byte(metric))
		labels := append(promMessage(before, 1, name), after...)
		s := b.byLabels[string(labels)]
		if s == nil {
			s = &promSeries{wire: bytes.Clone(labels), measurement: measurement}
			b.byLabels[string(labels)] = s
			b.ordered = append(b.ordered, s)
			b.size += len(labels) + 6 // upper bound on WriteRequest.timeseries framing
		} else if s.measurement != measurement {
			return fmt.Errorf("multiple measurements map to series %q", metric)
		} else if ms <= s.last {
			return fmt.Errorf("series %q requires strictly increasing millisecond timestamps", metric)
		}
		// TimeSeries.samples = 2; Sample.value = 1, Sample.timestamp = 2.
		var buf [20]byte
		sample := protowire.AppendFixed64(protowire.AppendTag(buf[:0], 1, protowire.Fixed64Type), math.Float64bits(v))
		sample = protowire.AppendVarint(protowire.AppendTag(sample, 2, protowire.VarintType), uint64(ms))
		n := len(s.wire)
		s.wire = promMessage(s.wire, 2, sample)
		s.last = ms
		b.size += len(s.wire) - n
		// Wide points repeat every label for each field. Bound this expansion.
		if b.size > 32<<20 {
			return errors.New("protobuf batch exceeds 32 MiB budget; reduce batch_size or point width")
		}
	}
	return nil
}

func encodeProm(d config.Destination, lines []byte) ([]byte, error) {
	b := promBatch{byLabels: make(map[string]*promSeries)}
	for i := 1; len(lines) > 0; i++ {
		var line []byte
		line, lines, _ = bytes.Cut(lines, []byte{'\n'})
		p, err := parseLine(line)
		if err == nil {
			err = b.add(p, d.AllowPrecisionLoss)
		}
		if err != nil {
			return nil, fmt.Errorf("prometheus: line %d: %w", i, err)
		}
	}
	req := make([]byte, 0, b.size)
	for _, s := range b.ordered {
		req = promMessage(req, 1, s.wire)
	}
	return snappy.Encode(nil, req), nil
}
