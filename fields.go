package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"unicode/utf8"

	"github.com/influxdata/influxdb/models"
)

// One row per field: dynamic LP schemas never require adding columns or
// representing integers as floats. Pointers distinguish NULL from zero.
type fieldRow struct {
	Time        int64    `json:"time_ns" parquet:"time_ns"`
	Measurement string   `json:"measurement" parquet:"measurement"`
	Tags        string   `json:"tags_json" parquet:"tags_json"`
	Key         string   `json:"field_key" parquet:"field_key"`
	Type        string   `json:"field_type" parquet:"field_type"`
	Float       *float64 `json:"float_value" parquet:"float_value,optional"`
	Int         *int64   `json:"int_value" parquet:"int_value,optional"`
	Uint        *uint64  `json:"uint_value" parquet:"uint_value,optional"`
	Bool        *bool    `json:"bool_value" parquet:"bool_value,optional"`
	String      *string  `json:"string_value" parquet:"string_value,optional"`
}

func (r fieldRow) size() int {
	size := 192 + len(r.Measurement) + len(r.Tags) + len(r.Key)
	if r.String != nil {
		size += len(*r.String)
	}
	return size
}
func fieldRows(lines []byte, emit func(fieldRow) error) error {
	for line := range bytes.Lines(lines) {
		line = bytes.TrimSuffix(line, []byte{'\n'})
		if !utf8.Valid(line) || bytes.IndexByte(line, 0) >= 0 {
			return errors.New("field export requires UTF-8 without NUL")
		}
		p, err := parseLine(line)
		if err != nil {
			return err
		}
		tags, err := json.Marshal(p.Tags().Map())
		if err != nil {
			return err
		}
		base := fieldRow{Time: p.UnixNano(), Measurement: string(p.Name()), Tags: string(tags)}
		it := p.FieldIterator()
		for it.Next() {
			row := base
			row.Key = string(it.FieldKey())
			switch it.Type() {
			case models.Integer:
				v, e := it.IntegerValue()
				if e != nil {
					return e
				}
				row.Type, row.Int = "int", &v
			case models.Unsigned:
				v, e := it.UnsignedValue()
				if e != nil {
					return e
				}
				row.Type, row.Uint = "uint", &v
			case models.Float:
				v, e := it.FloatValue()
				if e != nil || math.IsInf(v, 0) || math.IsNaN(v) {
					return errors.New("invalid float")
				}
				row.Type, row.Float = "float", &v
			case models.Boolean:
				v, e := it.BooleanValue()
				if e != nil {
					return e
				}
				row.Type, row.Bool = "bool", &v
			case models.String:
				v := it.StringValue()
				row.Type, row.String = "string", &v
			default:
				return errors.New("unsupported field type")
			}
			if err := emit(row); err != nil {
				return err
			}
		}
	}
	return nil
}

const maxExpanded = 32 << 20

func encodeClickHouse(data []byte) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	err := fieldRows(data, func(r fieldRow) error {
		if e := enc.Encode(r); e != nil {
			return e
		}
		if b.Len() > maxExpanded {
			return errors.New("expanded ClickHouse batch exceeds 32 MiB; reduce batch_size")
		}
		return nil
	})
	return b.Bytes(), err
}
