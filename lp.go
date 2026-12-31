package main

import (
	"bytes"
	"maps"
	"slices"
	"strings"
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
	additions      []lpAddition
	generalTags    bool
}

// One immutable configuration per scanner. Compile sorted, escaped fragments
// once instead of building a map, sorting and reparsing every new series.
type lpAddition struct{ key, pair []byte }

func (c *lpCache) initTags(tags map[string]string) {
	size := 0
	for k, v := range tags {
		size += len(k) + len(v) + 2
		if size > 4096 || !identifier([]byte(k)) || v == "" || strings.ContainsAny(v, "\\\r\n") || !models.ValidKeyToken(v) {
			c.generalTags = true
			return
		}
	}
	sorted := models.NewTags(tags)
	c.additions = make([]lpAddition, len(sorted))
	for i, t := range sorted {
		c.additions[i] = lpAddition{t.Key, sorted[i : i+1].HashKey()}
	}
}

func (c *lpCache) match(line []byte, cfg *config.Config) (int64, bool) {
	if len(line) > 4096 {
		return 0, false
	}
	if len(c.prefix) == 0 || !bytes.HasPrefix(line, c.prefix) {
		if !c.setPrefix(line, cfg) {
			return 0, false
		}
	}
	return lpValues(line[len(c.prefix):])
}

func (c *lpCache) setPrefix(line []byte, cfg *config.Config) bool {
	i := lpIdentEnd(line, 0)
	if i == 0 {
		return false
	}
	name := line[:i]
	// Invalidate before reusing tagged: even a failed merge must not poison a later hit.
	c.prefix = c.prefix[:0]
	c.tagLen = 0
	if cfg != nil && len(cfg.AddTags) > 0 && c.additions == nil && !c.generalTags {
		c.initTags(cfg.AddTags)
	}
	pending := c.additions
	var dst []byte
	if len(pending) > 0 {
		dst = append(c.tagged[:0], name...)
	}
	var prev []byte
	for i < len(line) && line[i] == ',' {
		start := i
		i = lpIdentEnd(line, start+1)
		if i == start+1 || i == len(line) || line[i] != '=' {
			return false
		}
		k := line[start+1 : i]
		// Validate even values that are going to be overwritten.
		value := i + 1
		i = lpIdentEnd(line, value)
		if i == value || bytes.Compare(prev, k) >= 0 {
			return false
		}
		prev = k
		if dst != nil {
			for len(pending) > 0 && bytes.Compare(pending[0].key, k) < 0 {
				dst = append(dst, pending[0].pair...)
				pending = pending[1:]
			}
			if len(pending) == 0 || !bytes.Equal(pending[0].key, k) {
				dst = append(dst, line[start:i]...)
			}
			// On equality the configured pair stays pending until the next key.
		}
	}
	if i == len(line) || line[i] != ' ' {
		return false
	}
	key := line[:i]
	i = lpIdentEnd(line, i+1)
	if i == len(key)+1 || i == len(line) || line[i] != '=' {
		return false
	}
	prefix := line[:i+1]
	if dst != nil {
		for _, tag := range pending {
			dst = append(dst, tag.pair...)
		}
		dst = append(dst, prefix[len(key):]...)
	} else if c.generalTags {
		// Preserve the original last-series cache for unusual configuration tokens.
		m := models.ParseTags(key).Map()
		maps.Copy(m, cfg.AddTags)
		dst = models.MakeKey(name, models.NewTags(m))
		dst = append(dst, prefix[len(key):]...)
		if len(dst) > 4096 {
			return false
		}
		if _, err := parseLine(append(dst, "0 1"...)); err != nil {
			return false
		}
	}
	if len(dst) > 4096 {
		return false
	}
	c.tagged = dst
	c.tagLen = len(dst)
	c.prefix = append(c.prefix, prefix...)
	c.rejected = cfg != nil && len(cfg.Measurements) > 0 && !slices.Contains(cfg.Measurements, string(name))
	return true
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

// Scan and validate in one pass; callers check the delimiter at the returned offset.
var lpIdentByte = func() (valid [256]bool) {
	for _, ch := range "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" {
		valid[ch] = true
	}
	return
}()

func lpIdentEnd(line []byte, i int) int {
	for i < len(line) && lpIdentByte[line[i]] {
		i++
	}
	return i
}

func identifier(b []byte) bool { return len(b) > 0 && lpIdentEnd(b, 0) == len(b) }
