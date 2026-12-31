package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

// These checks apply to the final LP, after transformations, including dry runs.
func checkedWriter(d config.Destination, write func([]byte) error) func([]byte) error {
	vm := d.Type == "victoriametrics"
	if !vm && d.Type != "questdb" && d.Type != "influxdb1" {
		return write
	}
	return func(line []byte) error {
		p, err := parseLine(line)
		if err != nil {
			return err
		}
		if !d.AllowPrecisionLoss && (vm && p.UnixNano()%1e6 != 0 || d.Type == "questdb" && p.UnixNano()%1e3 != 0) {
			return fmt.Errorf("%s: sub-resolution timestamp; align times or explicitly set destination.allow_precision_loss", d.Type)
		}
		const maxExact = 1<<53 - 1
		it := p.FieldIterator()
		for it.Next() {
			if !vm {
				if it.Type() == models.Unsigned {
					return fmt.Errorf("%s: unsigned field %q not supported by preset", d.Type, it.FieldKey())
				}
				continue
			}
			switch it.Type() {
			case models.Float:
			case models.Integer:
				v, e := it.IntegerValue()
				if e != nil || v > maxExact || v < -maxExact {
					return errors.New("victoriametrics: integer outside safe float64 range")
				}
			case models.Unsigned:
				v, e := it.UnsignedValue()
				if e != nil || v > maxExact {
					return errors.New("victoriametrics: unsigned integer outside safe float64 range")
				}
			default:
				return fmt.Errorf("victoriametrics: field %q must be numeric", it.FieldKey())
			}
		}
		return write(line)
	}
}

type batchWriter struct {
	gz         *gzip.Writer
	compressed bytes.Buffer
}

func (w *batchWriter) post(ctx context.Context, client *http.Client, endpoint, auth string, data []byte) error {
	if w.gz != nil {
		w.compressed.Reset()
		w.gz.Reset(&w.compressed)
		if _, err := w.gz.Write(data); err != nil {
			return err
		}
		if err := w.gz.Close(); err != nil {
			return err
		}
		// The transport may continue reading a request after returning its response.
		data = bytes.Clone(w.compressed.Bytes())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if w.gz != nil {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &writeFailure{resp.StatusCode, resp.Header.Get("Retry-After")}
	}
	return nil
}

func remote(ctx context.Context, c config.Config, s *stats, cancel context.CancelCauseFunc) (sink, error) {
	endpoint, auth := c.HTTPURL, os.Getenv(c.AuthEnv)
	if c.Destination != nil {
		var err error
		endpoint, auth, err = c.Destination.Resolve()
		if err != nil {
			return sink{}, err
		}
	} else if c.Target != nil {
		endpoint, auth = c.Target.Endpoint(true), c.Target.Authorization()
	}
	var cp *checkpoint
	if c.CheckpointPath != "" {
		var e error
		cp, e = openCheckpoint(ctx, c)
		if e != nil {
			return sink{}, fmt.Errorf("checkpoint: %w", e)
		}
	}
	workers := max(1, c.WriteWorkers)
	pace := pacing{limit: workers, batch: c.BatchSize}
	if c.Adaptive {
		pace.limit = 1
		pace.batch = max(1, c.BatchSize/2)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = workers
	client := &http.Client{Timeout: 30 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// No unbounded queue: the reader must acquire a slot before copying a batch.
	slots := make(chan *batchWriter, workers)
	for range workers {
		w := new(batchWriter)
		if c.Compress {
			w.gz = gzip.NewWriter(io.Discard)
		}
		slots <- w
	}
	var buf bytes.Buffer
	var wg sync.WaitGroup
	var accepted atomic.Int64
	n, seq := 0, 0
	var end position
	var slow atomic.Bool
	pending := 0
	// Checkpoint only after an entire window succeeds. A hole must never be skipped.
	drain := func() error {
		wg.Wait()
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if pending == 0 {
			return nil
		}
		pending = 0
		if c.Adaptive {
			pace.adjust(slow.Swap(false), workers, c.BatchSize)
		}
		if cp != nil {
			return cp.save(end)
		}
		return nil
	}
	flush := func() error {
		if n == 0 {
			return context.Cause(ctx)
		}
		var w *batchWriter
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case w = <-slots:
		}
		if err := context.Cause(ctx); err != nil {
			return err
		}
		seq++
		id, count := seq, n
		data := bytes.Clone(buf.Bytes())
		buf.Reset()
		n = 0
		send := func() {
			defer func() { slots <- w }()
			started := time.Now()
			attempts, err := retryPost(ctx, c.MaxRetries, func() error { return w.post(ctx, client, endpoint, auth, data) })
			if c.Adaptive && (attempts > 0 || time.Since(started) > time.Second) {
				slow.Store(true)
			}
			if err != nil {
				cancel(fmt.Errorf("batch %d (%d lines): %w", id, count, err))
				return
			}
			accepted.Add(int64(count))
		}
		pending++
		if workers == 1 {
			send()
		} else {
			wg.Go(send)
		}
		if (cp != nil || c.Adaptive) && pending >= pace.limit {
			return drain()
		}
		return context.Cause(ctx)
	}
	return sink{progress: cp, write: func(line []byte) error {
		if buf.Len()+len(line)+1 > maxLine {
			if err := flush(); err != nil {
				return err
			}
		}
		if cp != nil {
			end = cp.current
		}
		buf.Write(line)
		buf.WriteByte('\n')
		n++
		if n >= pace.batch {
			return flush()
		}
		return nil
	}, finish: func() error {
		if err := flush(); err != nil {
			return err
		}
		if err := drain(); err != nil {
			return err
		}
		if cp != nil {
			return cp.save(position{File: len(cp.files)})
		}
		return nil
	}, cleanup: func() {
		wg.Wait()
		s.accepted = accepted.Load()
		client.CloseIdleConnections()
		if cp != nil {
			cp.lock.Close()
		}
	}}, nil
}
