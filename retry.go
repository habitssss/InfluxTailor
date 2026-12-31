package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type writeFailure struct {
	status int
	wait   string
}

func (e *writeFailure) Error() string {
	return fmt.Sprintf("HTTP write failed: %d %s", e.status, http.StatusText(e.status))
}

// Never shorten a long server embargo: fail the job rather than retrying early.
func retryDelay(err error, attempt int) (time.Duration, bool) {
	var neterr net.Error
	delay := min(10*time.Second, 250*time.Millisecond<<attempt)
	delay += time.Duration(rand.Int64N(int64(delay / 4)))
	if status, ok := errors.AsType[*writeFailure](err); ok {
		switch status.status {
		case 408, 429, 500, 502, 503, 504:
		default:
			return 0, false
		}
		if h := strings.TrimSpace(status.wait); h != "" {
			if seconds, e := strconv.ParseUint(h, 10, 64); e == nil {
				if seconds > 60 {
					return 0, false
				}
				delay = max(delay, time.Duration(seconds)*time.Second)
			} else if until, e := http.ParseTime(h); e == nil {
				delay = max(delay, time.Until(until))
			} else {
				return 0, false
			}
		}
	} else if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && (!errors.As(err, &neterr) || !neterr.Timeout() && !isNetworkOp(err)) {
		return 0, false
	}
	return delay, delay <= time.Minute
}
func isNetworkOp(err error) bool { var op *net.OpError; return errors.As(err, &op) }
func retryPost(ctx context.Context, limit int, send func() error) (int, error) {
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return attempt, context.Cause(ctx)
		}
		err := send()
		if err == nil || attempt >= limit {
			return attempt, err
		}
		d, ok := retryDelay(err, attempt)
		if !ok {
			return attempt, err
		}
		select {
		case <-ctx.Done():
			return attempt, context.Cause(ctx)
		case <-time.After(d):
		}
	}
}

// Increase gradually after sustained success; back off on retries or slow windows.
type pacing struct{ limit, batch, healthy int }

func (p *pacing) adjust(congested bool, maxWorkers, maxRows int) {
	if congested {
		p.limit = max(1, p.limit/2)
		p.batch = max(1, p.batch/2)
		p.healthy = 0
		return
	}
	p.healthy++
	if p.healthy >= 3 {
		p.healthy = 0
		p.limit = min(maxWorkers, p.limit+1)
		p.batch += min(maxRows-p.batch, max(1, p.batch/4))
	}
}
