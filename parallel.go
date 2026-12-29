package main

import (
	"context"
	"errors"
	"runtime"
	"sync"

	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

const (
	chunkBlocks = 8
	chunkLimit  = 512 << 10
)

var errChunkFull = errors.New("encoded chunk exceeds parallel buffer")

type exportChunk struct {
	batch  typedBlock
	data   []byte
	counts stats
	err    error
}

func (c *exportChunk) appendLine(line []byte) error {
	if len(c.data)+len(line)+1 > chunkLimit {
		return errChunkFull
	}
	c.data = append(c.data, line...)
	c.data = append(c.data, '\n')
	return nil
}

// Parallelize only large, unfiltered series destined for a file. Bounded
// chunks are committed in index order. Join readers before closing the mmap.
func (s *source) parallelSeries(ctx context.Context, r *tsm1.TSMReader, entries []tsm1.IndexEntry, prefix []byte) (int, error) {
	workers := min(runtime.GOMAXPROCS(0), 8)
	if workers < 2 {
		return 0, nil
	}
	if len(s.chunks) != workers {
		s.chunks = make([]exportChunk, workers)
	}
	chunks := s.chunks
	for i := range chunks {
		c := &chunks[i]
		c.batch.prefix = len(prefix)
		c.batch.line = append(c.batch.line[:0], prefix...)
		if c.data == nil {
			c.data = make([]byte, 0, chunkLimit)
		}
	}
	done := 0
	for done < len(entries) {
		var wg sync.WaitGroup
		active := min(workers, (len(entries)-done+chunkBlocks-1)/chunkBlocks)
		for i := range active {
			c := &chunks[i]
			first := done + i*chunkBlocks
			part := entries[first:min(first+chunkBlocks, len(entries))]
			wg.Go(func() {
				c.data = c.data[:0]
				c.counts = stats{}
				local := source{stats: &c.counts, write: c.appendLine}
				for j := range part {
					data, err := readBlock(r, &part[j])
					if err != nil {
						c.err = err
						return
					}
					if c.err = c.batch.export(ctx, data, &local, nil, false); c.err != nil {
						return
					}
				}
			})
		}
		wg.Wait()
		for i := range active {
			c := &chunks[i]
			// For unusually long series keys or blocks, resume the serial path at
			// the first uncommitted block instead of allocating bigger buffers.
			if c.err == errChunkFull {
				return done, nil
			}
			if c.err != nil {
				return done, c.err
			}
			if err := ctx.Err(); err != nil {
				return done, err
			}
			if err := s.bulk(c.data); err != nil {
				return done, err
			}
			s.read += c.counts.read
			s.prepared += c.counts.prepared
			done = min(done+chunkBlocks, len(entries))
		}
	}
	return done, nil
}
