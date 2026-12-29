package main

import (
	"bytes"
	"maps"
	"slices"
	"time"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

// Cache only the last validated series and first field name, never a field value
// or timestamp. The copied prefix cannot alias bufio.Scanner's next input.
type lpCache struct {
	prefix, tagged []byte
	tagLen         int
	rejected       bool
}

func (c *lpCache) match(line []byte, cfg *config.Config) (int64, bool) {
	if len(line) > 4096 {
		return 0, false
	}
	if len(c.prefix) == 0 || !bytes.HasPrefix(line, c.prefix) {
		key, rest, ok := bytes.Cut(line, []byte(" "))
		if !ok {
			return 0, false
		}
		name, tags, hasTags := bytes.Cut(key, []byte(","))
		if !identifier(name) {
			return 0, false
		}
		var prev []byte
		for hasTags {
			var pair []byte
			pair, tags, hasTags = bytes.Cut(tags, []byte(","))
			k, v, ok := bytes.Cut(pair, []byte("="))
			// Unsorted, repeated or escaped keys need the full InfluxDB parser.
			if !ok || !identifier(k) || !identifier(v) || bytes.Compare(prev, k) >= 0 {
				return 0, false
			}
			prev = k
		}
		field, _, ok := bytes.Cut(rest, []byte("="))
		if !ok || !identifier(field) {
			return 0, false
		}
		prefix := line[:len(key)+len(field)+2]
		if cfg != nil && len(cfg.AddTags) > 0 {
			m := models.ParseTags(key).Map()
			maps.Copy(m, cfg.AddTags)
			tagged := models.MakeKey(name, models.NewTags(m))
			tagged = append(tagged, prefix[len(key):]...)
			if len(tagged) > 4096 {
				return 0, false
			}
			if _, err := parseLine(append(tagged, "0 1"...)); err != nil {
				return 0, false
			}
			c.tagged = tagged
			c.tagLen = len(tagged)
		}
		c.prefix = append(c.prefix[:0], prefix...)
		c.rejected = cfg != nil && len(cfg.Measurements) > 0 && !slices.Contains(cfg.Measurements, string(name))
	}
	rest := line[len(c.prefix):]
	return lpValues(rest)
}

func (c *lpCache) process(line []byte, s *source) (bool, error) {
	ts, ok := c.match(line, &s.cfg)
	if !ok {
		return false, nil
	}
	s.read++
	if c.rejected || (s.cfg.Start != nil && time.Unix(0, ts).Before(*s.cfg.Start)) || (s.cfg.End != nil && !time.Unix(0, ts).Before(*s.cfg.End)) {
		s.filtered++
		return true, nil
	}
	if c.tagLen != 0 {
		c.tagged = append(c.tagged[:c.tagLen], line[len(c.prefix):]...)
		line = c.tagged
	}
	s.prepared++
	return true, s.write(line)
}

// Recognize a strict canonical subset. Extra precision, unusual escaping and
// boundary integers are deliberately left to the general parser.
func lpValues(rest []byte) (int64, bool) {
	for {
		i := 0
		for i < len(rest) && rest[i] != ',' && rest[i] != ' ' {
			i++
		}
		if i == len(rest) || !lpScalar(rest[:i]) {
			return 0, false
		}
		if rest[i] == ' ' {
			ts := rest[i+1:]
			if len(ts) == 0 || len(ts) > 19 || ts[0] == '0' || len(ts) == 19 && ts[0] > '8' {
				return 0, false
			}
			var ns int64
			for _, v := range ts {
				if v < '0' || v > '9' {
					return 0, false
				}
				ns = ns*10 + int64(v-'0')
			}
			return ns, true
		}
		field, next, ok := bytes.Cut(rest[i+1:], []byte("="))
		if !ok || !identifier(field) {
			return 0, false
		}
		rest = next
	}
}

func lpScalar(v []byte) bool {
	if len(v) == 0 || len(v) > 18 {
		return false
	}
	if v[0] == 't' || v[0] == 'f' {
		return string(v) == "true" || string(v) == "false"
	}
	if v[len(v)-1] == 'u' {
		return digits(v[:len(v)-1])
	}
	if v[0] == '-' {
		v = v[1:]
		if len(v) == 0 {
			return false
		}
	}
	if v[len(v)-1] == 'i' {
		return digits(v[:len(v)-1])
	}
	for i, d := range v {
		if d == '.' {
			return i != 0 && digits(v[i+1:])
		}
		if d < '0' || d > '9' {
			return false
		}
	}
	return true
}

func digits(b []byte) bool {
	for _, v := range b {
		if v < '0' || v > '9' {
			return false
		}
	}
	return len(b) > 0
}

func identifier(b []byte) bool {
	for _, v := range b {
		if !(v >= 'a' && v <= 'z' || v >= 'A' && v <= 'Z' || v >= '0' && v <= '9' || v == '_' || v == '-') {
			return false
		}
	}
	return len(b) > 0
}
