package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"influxtailor/config"
)

type sink struct {
	bulk    func([]byte) error
	write   func([]byte) error
	finish  func() error
	cleanup func()
}

func newSink(ctx context.Context, c config.Config, dry bool, s *stats) (sink, error) {
	if dry {
		return sink{write: func([]byte) error { return nil }, finish: func() error { return nil }, cleanup: func() {}}, nil
	}
	if c.HTTPURL != "" || c.Target != nil {
		return remote(ctx, c, s), nil
	}
	path := c.OutputPath
	if strings.HasSuffix(path, ".tsm") || strings.HasSuffix(path, ".tombstone") || strings.HasSuffix(path, ".wal") {
		return sink{}, errors.New("refusing database output path")
	}

	if dst, e := os.Lstat(path); e == nil {
		if !c.Overwrite || !dst.Mode().IsRegular() {
			return sink{}, errors.New("output exists; use overwrite: true for regular files")
		}
		for _, src := range []string{c.DataPath, c.Script} {
			if info, e := os.Stat(src); e == nil && os.SameFile(info, dst) {
				return sink{}, errors.New("output would overwrite input")
			}
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return sink{}, e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".influxtailor-*")
	if e != nil {
		return sink{}, e
	}
	var w io.Writer = f
	var gz *gzip.Writer
	if c.Compress {
		gz = gzip.NewWriter(w)
		w = gz
	}
	bw := bufio.NewWriterSize(w, 512<<10)
	return sink{
		bulk: func(data []byte) error { _, err := bw.Write(data); return err },
		write: func(line []byte) error {
			if _, err := bw.Write(line); err != nil {
				return err
			}
			return bw.WriteByte('\n')
		},
		cleanup: func() { f.Close(); os.Remove(f.Name()) },
		finish: func() error {
			if e := bw.Flush(); e != nil {
				return e
			}
			if gz != nil {
				if e := gz.Close(); e != nil {
					return e
				}
			}
			if e := f.Sync(); e != nil {
				return e
			}
			if e := f.Close(); e != nil {
				return e
			}
			if c.Overwrite {
				return os.Rename(f.Name(), path)
			}
			return os.Link(f.Name(), path)
		}}, nil
}

func remote(ctx context.Context, c config.Config, s *stats) sink {
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	auth := os.Getenv(c.AuthEnv)
	if c.Target != nil {
		c.HTTPURL = c.Target.Endpoint(true)
		auth = c.Target.Authorization()
	}
	var buf, compressed bytes.Buffer
	var gz *gzip.Writer
	if c.Compress {
		gz = gzip.NewWriter(&compressed)
	}
	n := 0
	flush := func() error {
		if n == 0 {
			return nil
		}
		data := buf.Bytes()
		if c.Compress {
			compressed.Reset()
			gz.Reset(&compressed)
			if _, e := gz.Write(data); e != nil {
				return e
			}
			if e := gz.Close(); e != nil {
				return e
			}
			data = compressed.Bytes()
		}
		// An HTTP transport can finish reading the body after returning a response.
		// Do not share mutable compression buffers with it.
		req, e := http.NewRequestWithContext(ctx, "POST", c.HTTPURL, bytes.NewReader(bytes.Clone(data)))
		if e != nil {
			return e
		}
		req.Header.Set("Content-Type", "text/plain; charset=utf-8")
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if c.Compress {
			req.Header.Set("Content-Encoding", "gzip")
		}
		resp, e := client.Do(req)
		if e != nil {
			return e
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP write failed: %s", resp.Status)
		}
		s.accepted += int64(n)
		buf.Reset()
		n = 0
		return nil
	}
	return sink{write: func(line []byte) error {
		if buf.Len()+len(line)+1 > maxLine {
			if e := flush(); e != nil {
				return e
			}
		}
		buf.Write(line)
		buf.WriteByte('\n')
		n++
		if n >= c.BatchSize {
			return flush()
		}
		return nil
	}, finish: flush, cleanup: client.CloseIdleConnections}
}
