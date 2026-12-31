//go:build !linux && !darwin && !freebsd

package main

import (
	"errors"
	"os"
)

func lockCheckpoint(string) (*os.File, error) {
	return nil, errors.New("checkpoint locking unavailable on this platform")
}
