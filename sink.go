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
	if dry {
		return sink{write: func([]byte) error { return nil }, finish: func() error { return nil }, cleanup: func() {}}, nil
	}
	if c.HTTPURL != "" || c.Target != nil || c.Destination != nil {
		return remote(ctx, c, s, cancel)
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
