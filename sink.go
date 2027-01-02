package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"influxtailor/config"
)

type sink struct {
	progress *checkpoint
	bulk     func([]byte) error
	write    func([]byte) error
	finish   func() error
	cleanup  func()
}

func newSink(ctx context.Context, c config.Config, dry bool, s *stats, cancel context.CancelCauseFunc) (sink, error) {
	if c.Destination != nil {
		switch c.Destination.Type {
		case "prometheus", "iotdb", "clickhouse", "timescaledb":
			return remote(ctx, c, s, cancel, dry)
		}
	}
	isParquet := strings.HasSuffix(c.OutputPath, ".parquet")
	if dry {
		write := func([]byte) error { return nil }
		if isParquet {
			write = func(line []byte) error { return fieldRows(line, func(fieldRow) error { return nil }) }
		}
		return sink{write: write, finish: func() error { return nil }, cleanup: func() {}}, nil
	}
	if c.HTTPURL != "" || c.Target != nil || c.Destination != nil {
		return remote(ctx, c, s, cancel, false)
	}
	path := c.OutputPath
	if strings.HasSuffix(path, ".tsm") || strings.HasSuffix(path, ".tombstone") || strings.HasSuffix(path, ".wal") {
		return sink{}, errors.New("refusing database output path")
	}

	if dst, e := os.Lstat(path); e == nil {
		if !c.Overwrite || !dst.Mode().IsRegular() {
			return sink{}, errors.New("output exists; use overwrite: true for regular files")
		}
		for _, src := range append([]string{c.DataPath, c.Script}, c.DataPaths...) {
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
	var out sink
	if isParquet {
		out = parquetSink(f, c.Compress)
	} else {
		out = lpSink(f, c.Compress)
	}
	out.cleanup = func() { f.Close(); os.Remove(f.Name()) }
	finish := out.finish
	out.finish = func() error {
		if err := finish(); err != nil {
			return err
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
	}
	return out, nil
}

func lpSink(w io.Writer, compress bool) sink {
	var gz *gzip.Writer
	if compress {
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

		finish: func() error {
			if e := bw.Flush(); e != nil {
				return e
			}
			if gz != nil {
				if e := gz.Close(); e != nil {
					return e
				}
			}
			return nil
		}}
}
