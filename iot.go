package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

func checkIoT(body []byte) error {
	var status struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(body, &status) != nil || status.Code == 0 {
		return errors.New("iotdb: invalid insertRecords response")
	}
	if status.Code != 200 {
		return fmt.Errorf("iotdb: insertRecords failed (code %d); partial writes possible", status.Code)
	}
	return nil
}

// IoTDB REST v2 takes one row per device/timestamp, with parallel field arrays.
type iotRecords struct {
	Devices      []string   `json:"devices"`
	Timestamps   []int64    `json:"timestamps"`
	Measurements [][]string `json:"measurements_list"`
	Types        [][]string `json:"data_types_list"`
	Values       [][]any    `json:"values_list"`
	Aligned      bool       `json:"is_aligned"`
}

// A single node per Influx series avoids prefix conflicts. LP parsing sorts tags.
func iotDevice(database string, p models.Point) string {
	var b strings.Builder
	b.WriteString(database)
	b.WriteString(".m_")
	b.WriteString(hex.EncodeToString(p.Name()))
	for _, tag := range p.Tags() {
		b.WriteString("_t_")
		b.WriteString(hex.EncodeToString(tag.Key))
		b.WriteByte('_')
		b.WriteString(hex.EncodeToString(tag.Value))
	}
	return b.String()
}

func encodeIoT(d config.Destination, lines []byte) ([]byte, error) {
	var r iotRecords
	budget := maxExpanded
	type series struct{ device, field string }
	types := make(map[series]string)
	for line := range bytes.Lines(lines) {
		p, err := parseLine(line)
		if err != nil {
			return nil, fmt.Errorf("iotdb: invalid point %d: %w", len(r.Devices)+1, err)
		}
		if !d.AllowPrecisionLoss && p.UnixNano()%1e6 != 0 {
			return nil, errors.New("iotdb: sub-millisecond timestamp; align times or explicitly set destination.allow_precision_loss")
		}
		device := iotDevice(d.Database, p)
		var fields, kinds []string
		var values []any
		seen := make(map[string]bool)
		it := p.FieldIterator()
		for it.Next() {
			field := "f_" + hex.EncodeToString(it.FieldKey())
			budget -= len(device) + len(field) + 128
			if budget < 0 {
				return nil, errors.New("iotdb: expanded batch too large; reduce batch_size or field count")
			}
			if seen[field] {
				return nil, fmt.Errorf("iotdb: duplicate field %s", field)
			}
			seen[field] = true
			var kind string
			var value any
			switch it.Type() {
			case models.Integer:
				kind = "INT64"
				value, err = it.IntegerValue()
			case models.Float:
				kind = "DOUBLE"
				value, err = it.FloatValue()
			case models.Boolean:
				kind = "BOOLEAN"
				value, err = it.BooleanValue()
			case models.String:
				kind = "TEXT"
				s := it.StringValue()
				if !utf8.ValidString(s) {
					return nil, errors.New("iotdb: invalid UTF-8 text")
				}
				value = s
			case models.Unsigned:
				return nil, errors.New("iotdb: unsigned fields not supported")
			default:
				return nil, fmt.Errorf("iotdb: unsupported field %s", field)
			}
			if err != nil {
				return nil, fmt.Errorf("iotdb: field %s: %w", field, err)
			}
			key := series{device, field}
			if old := types[key]; old != "" && old != kind {
				return nil, fmt.Errorf("iotdb: conflicting types for %s.%s: %s and %s", device, field, old, kind)
			}
			types[key] = kind
			fields = append(fields, field)
			kinds = append(kinds, kind)
			values = append(values, value)
		}
		r.Devices = append(r.Devices, device)
		r.Timestamps = append(r.Timestamps, p.Time().UnixMilli())
		r.Measurements = append(r.Measurements, fields)
		r.Types = append(r.Types, kinds)
		r.Values = append(r.Values, values)
	}
	if len(r.Devices) == 0 {
		return nil, errors.New("iotdb: empty batch")
	}
	return json.Marshal(r)
}
