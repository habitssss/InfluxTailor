package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

// Use the original 2.0 query API and Flux syntax, not newer SQL or Flight endpoints.
func queryBucket(ctx context.Context, c config.Config, send emit) error {
	db := c.Source
	// Escape Flux string interpolation as well as literal quotes and backslashes.
	bucket := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `${`, `\${`).Replace(db.Bucket)
	query := fmt.Sprintf(`from(bucket: "%s") |> range(start: %s, stop: %s)`, bucket, c.Start.UTC().Format(time.RFC3339Nano), c.End.UTC().Format(time.RFC3339Nano))
	body, err := json.Marshal(map[string]any{"query": query, "type": "flux", "dialect": map[string]any{"header": true, "annotations": []string{"datatype", "group", "default"}, "dateTimeFormat": "RFC3339Nano"}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", db.Endpoint(false), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", db.Authorization())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/csv")
	client := http.Client{Timeout: 30 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("InfluxDB query failed: %s", resp.Status)
	}
	if err := readFlux(resp.Body, send); err != nil {
		return fmt.Errorf("InfluxDB query stream: %w", err)
	}
	return nil
}

func fluxValue(typ, s string) (any, error) {
	switch typ {
	case "long":
		return strconv.ParseInt(s, 10, 64)
	case "unsignedLong":
		return strconv.ParseUint(s, 10, 64)
	case "double":
		return strconv.ParseFloat(s, 64)
	case "boolean":
		return strconv.ParseBool(s)
	case "string":
		return s, nil
	default:
		return nil, fmt.Errorf("unsupported Flux field type %q", typ)
	}
}

// Each annotated CSV table may change column order, tag keys and _value type.
// Flux can also report a query failure in a new table after sending HTTP 200.
func readFlux(body io.Reader, send emit) error {
	r := csv.NewReader(body)
	r.FieldsPerRecord = -1
	var types, defaults, header []string
	var col map[string]int
	for {
		row, err := r.Read()
		if err == io.EOF {
			if len(types) > 0 && header == nil {
				return io.ErrUnexpectedEOF
			}
			return nil
		}
		if err != nil {
			return err
		}
		switch row[0] {
		case "#datatype":
			types = row
			header = nil
			defaults = nil
			continue
		case "#default":
			defaults = row
			continue
		case "#group":
			continue
		case "":
		default:
			return errors.New("expected annotated Flux CSV")
		}
		if len(row) > 1 && row[1] == "error" {
			return errors.New("server reported a Flux stream error")
		}
		if len(row) != len(types) || len(row) < 5 {
			return errors.New("invalid Flux column count")
		}
		if header == nil {
			header = row
			col = make(map[string]int, len(row))
			for i, k := range row {
				if _, exists := col[k]; exists {
					return fmt.Errorf("duplicate Flux column %q", k)
				}
				col[k] = i
			}
			for _, k := range []string{"_measurement", "_time", "_field", "_value"} {
				if col[k] == 0 {
					return fmt.Errorf("missing Flux column %s", k)
				}
			}
			continue
		}
		for i, v := range row {
			if v == "" && i < len(defaults) {
				row[i] = defaults[i]
			}
		}
		ts, err := time.Parse(time.RFC3339Nano, row[col["_time"]])
		if err != nil {
			return err
		}
		idx := col["_value"]
		v, err := fluxValue(types[idx], row[idx])
		if err != nil {
			return err
		}
		tags := map[string]string{}
		for i, k := range header {
			switch k {
			case "", "result", "table", "_start", "_stop", "_time", "_field", "_value", "_measurement":
				continue
			}
			if row[i] != "" {
				tags[k] = row[i]
			}
		}
		p, err := models.NewPoint(row[col["_measurement"]], models.NewTags(tags), models.Fields{row[col["_field"]]: v}, ts)
		if err != nil {
			return err
		}
		if err = send(p); err != nil {
			return err
		}
	}
}
