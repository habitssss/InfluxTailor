package main

import (
	"io"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// Bound expanded row group size as well as row count: many fields can
// repeat the same large tag set. Never write a gzip wrapper around Parquet.
func parquetSink(w io.Writer, compress bool) sink {
	options := []parquet.WriterOption{parquet.MaxRowsPerRowGroup(65536)}
	if compress {
		options = append(options, parquet.Compression(&zstd.Codec{}))
	}
	pw := parquet.NewGenericWriter[fieldRow](w, options...)
	rows := make([]fieldRow, 0, 1024)
	groupBytes := 0
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		n, err := pw.Write(rows)
		if err == nil && n != len(rows) {
			return io.ErrShortWrite
		}
		clear(rows)
		rows = rows[:0]
		return err
	}
	emit := func(r fieldRow) error {
		rows = append(rows, r)
		groupBytes += r.size()
		if groupBytes >= 8<<20 {
			if err := flush(); err != nil {
				return err
			}
			groupBytes = 0
			return pw.Flush()
		}
		if len(rows) == cap(rows) {
			return flush()
		}
		return nil
	}
	return sink{write: func(line []byte) error { return fieldRows(line, emit) }, finish: func() error {
		if err := flush(); err != nil {
			return err
		}
		return pw.Close()
	}}
}
