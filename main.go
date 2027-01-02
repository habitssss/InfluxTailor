package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

func init() { models.EnableUintSupport() }

func main() {
	path := flag.String("config", "config.yml", "YAML job file")
	dry := flag.Bool("dry-run", false, "validate and transform without writing")
	metrics := flag.Bool("runtime-stats", false, "report heap, GC and HTTP connections every minute and at exit")
	flag.Parse()
	c, e := config.LoadConfig(*path)
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var finishTrace func()
	if *metrics {
		ctx, finishTrace = traceRuntime(ctx)
	}
	start := time.Now()
	s, e := run(ctx, *c, *dry)
	stop()
	if finishTrace != nil {
		finishTrace()
	}
	fmt.Fprintf(os.Stderr, "dry_run=%t files=%d read=%d filtered=%d prepared=%d http_accepted=%d elapsed=%s\n", *dry, s.files, s.read, s.filtered, s.prepared, s.accepted, time.Since(start).Round(time.Millisecond))
	if c.Destination != nil && c.Destination.Type == "timescaledb" {
		fmt.Fprintf(os.Stderr, "copy_accepted=%d\n", s.copied)
	}
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}

type stats struct{ files, read, filtered, prepared, accepted, copied int64 }
type emit func(models.Point) error

func run(ctx context.Context, c config.Config, dry bool) (s stats, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if e := c.Validate(); e != nil {
		return s, e
	}
	tr, closeFn, e := loadScript(ctx, c.Script)
	if e != nil {
		return s, e
	}
	defer closeFn()
	out, e := newSink(ctx, c, dry, &s, cancel)
	if e != nil {
		return s, e
	}
	defer func() {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		if err != nil {
			cancel(err)
		}
		out.cleanup()
	}()
	if c.Destination != nil {
		out.write = checkedWriter(*c.Destination, out.write)
	}
	var scratch []byte
	var validator lpCache
	process := func(p models.Point) error {
		if e := ctx.Err(); e != nil {
			return e
		}
		s.read++
		if (len(c.Measurements) > 0 && !slices.Contains(c.Measurements, string(p.Name()))) || (c.Start != nil && p.Time().Before(*c.Start)) || (c.End != nil && !p.Time().Before(*c.End)) {
			s.filtered++
			return nil
		}
		if len(c.AddTags) > 0 {
			tags := p.Tags().Map()
			maps.Copy(tags, c.AddTags)
			p.SetTags(models.NewTags(tags))
		}
		if tr != nil {
			q, err := tr(p)
			if err != nil {
				return fmt.Errorf("transform: %w", err)
			}
			if q == nil {
				s.filtered++
				return nil
			}
			p = q
		}
		scratch = p.AppendString(scratch[:0])
		line := scratch
		if len(line)+1 > maxLine || bytes.ContainsAny(line, "\r\n") {
			return errors.New("oversized or multiline output")
		}
		if _, valid := validator.match(line, nil); !valid {
			if _, err := parseLine(line); err != nil {
				return fmt.Errorf("invalid output: %w", err)
			}
		}
		s.prepared++
		return out.write(line)
	}
	if c.Source != nil {
		e = queryBucket(ctx, c, process)
	} else {
		src := source{progress: out.progress, cfg: c, send: process, write: out.write, bulk: out.bulk, stats: &s}
		if c.DataPath == "-" {
			stop := context.AfterFunc(ctx, func() { os.Stdin.Close() })
			defer stop()
			e = src.scanLP(ctx, os.Stdin)
		} else {
			e = src.extract(ctx)
		}
	}
	if e != nil {
		return s, e
	}
	if e = ctx.Err(); e != nil {
		return s, e
	}
	return s, out.finish()
}
