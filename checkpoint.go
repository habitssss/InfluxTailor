package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"influxtailor/config"
)

// Position after an emitted record. LP offsets are uncompressed byte counts.
// A TSM cursor identifies the next raw sample in the current block.
type position struct {
	File, Key, Block, Sample int
	Offset                   int64
}
type checkpoint struct {
	path, identity string
	files          []inputFile
	start, current position
	lock           *os.File
}

type record struct {
	Job    string
	Next   position
	Digest string
}

func (r record) digest() string {
	r.Digest = ""
	b, _ := json.Marshal(r)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func openCheckpoint(ctx context.Context, c config.Config, targetIdentity ...string) (*checkpoint, error) {
	paths := c.DataPaths
	if len(paths) == 0 {
		paths = []string{c.DataPath}
	}
	files, err := inputFiles(ctx, paths)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode(c); err != nil {
		return nil, err
	}
	if len(targetIdentity) > 0 {
		if err := enc.Encode(targetIdentity); err != nil {
			return nil, err
		}
	}
	for _, file := range files {
		names := []string{file.name}
		if file.tsm {
			names = append(names, strings.TrimSuffix(file.name, ".tsm")+".tombstone")
		}
		for _, name := range names {
			abs, e := filepath.Abs(name)
			if e != nil {
				return nil, e
			}
			info, e := os.Stat(abs)
			if e != nil {
				if name != file.name && os.IsNotExist(e) {
					continue
				}
				return nil, e
			}
			if err := enc.Encode([]any{abs, info.Size(), info.ModTime().UnixNano()}); err != nil {
				return nil, err
			}
		}
	}
	p := &checkpoint{path: c.CheckpointPath, identity: fmt.Sprintf("v1:%x", h.Sum(nil)), files: files}
	lock, err := lockCheckpoint(p.path + ".lock")
	if err != nil {
		return nil, err
	}
	p.lock = lock
	if err := p.load(); err != nil {
		lock.Close()
		return nil, err
	}
	return p, nil
}
func (p *checkpoint) load() error {
	info, e := os.Lstat(p.path)
	if os.IsNotExist(e) {
		return p.save(position{})
	}
	if e != nil {
		return e
	}
	if !info.Mode().IsRegular() || info.Size() > 4096 {
		return errors.New("invalid checkpoint file")
	}
	b, e := os.ReadFile(p.path)
	if e != nil {
		return e
	}
	var r record
	if json.Unmarshal(b, &r) != nil || r.Job != p.identity || r.Digest != r.digest() || r.Next.File < 0 || r.Next.File > len(p.files) {
		return errors.New("checkpoint corrupt or configuration/input snapshot changed")
	}
	p.start = r.Next
	if p.start.File < len(p.files) {
		p.files[p.start.File].offset = p.start.Offset
	}
	return nil
}
func (p *checkpoint) save(next position) error {
	r := record{Job: p.identity, Next: next}
	r.Digest = r.digest()
	dir := filepath.Dir(p.path)
	f, e := os.CreateTemp(dir, ".progress-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	e = json.NewEncoder(f).Encode(r)
	if e == nil {
		e = f.Sync()
	}
	if e = errors.Join(e, f.Close()); e != nil {
		return e
	}
	if e = os.Rename(f.Name(), p.path); e != nil {
		return e
	}
	d, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
