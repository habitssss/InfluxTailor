package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

type inputFile struct {
	offset   int64
	name     string
	tsm      bool
	nextRoot int // first file of the next configured path
}

// Check all roots before sending anything (HTTP writes cannot be rolled back).
// Input snapshots must remain unchanged throughout the run. Bucket by size and
// mtime to limit SameFile comparisons without depending on Unix inode types.
func inputFiles(ctx context.Context, paths []string) ([]inputFile, error) {
	type identity struct{ size, mtime int64 }
	seen := make(map[identity][]os.FileInfo)
	var files []inputFile
	for _, root := range paths {
		first := len(files)
		err := filepath.WalkDir(root, func(name string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !d.Type().IsRegular() {
				return nil
			}
			tsm := strings.HasSuffix(name, ".tsm")
			if !tsm && (name != root || !(strings.HasSuffix(name, ".lp") || strings.HasSuffix(name, ".lp.gz"))) {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			id := identity{info.Size(), info.ModTime().UnixNano()}
			for _, old := range seen[id] {
				if os.SameFile(info, old) {
					return fmt.Errorf("duplicate input: %s", name)
				}
			}
			seen[id] = append(seen[id], info)
			files = append(files, inputFile{name: name, tsm: tsm})
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(files) == first {
			return nil, fmt.Errorf("%s: no input: expected .tsm files or a single .lp/.lp.gz file", root)
		}
		for i := first; i < len(files); i++ {
			files[i].nextRoot = len(files)
		}
	}
	return files, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

const readAheadSize = 256 << 10

// Each slot owns one reusable buffer. Pipe writes block until the ordered
// scanner consumes the bytes; closing the reader releases a blocked producer.
type readSlot struct {
	buf  []byte
	pipe *io.PipeReader
	done chan error
}

func (r *readSlot) start(ctx context.Context, file inputFile, current bool) {
	if file.tsm && current {
		return
	} // mmap directly; no benefit to warming synchronously
	if r.buf == nil {
		r.buf = make([]byte, readAheadSize)
	}
	r.done = make(chan error, 1)
	if file.tsm {
		go func() { r.done <- warmTSM(ctx, file.name, r.buf) }()
		return
	}
	pr, pw := io.Pipe()
	r.pipe = pr
	go func() {
		err := withLP(ctx, file.name, file.offset, func(src io.Reader) error {
			_, err := io.CopyBuffer(pw, contextReader{ctx, src}, r.buf)
			return err
		})
		pw.CloseWithError(err)
		r.done <- err
	}()
}
func (r *readSlot) stop() error {
	if r.pipe != nil {
		r.pipe.Close()
		r.pipe = nil
	}
	if r.done == nil {
		return nil
	}
	err := <-r.done
	r.done = nil
	return err
}

// Prime a bounded prefix and the index tail via ordinary cached reads. Only
// the ordered consumer opens a TSMReader, maps the file and checks tombstones.
func warmTSM(ctx context.Context, name string, buf []byte) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	const prefix = 4 << 20
	for off := int64(0); off < info.Size(); {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if off >= prefix {
			off = max(off, info.Size()-int64(len(buf)))
		}
		n, err := f.ReadAt(buf[:min(int64(len(buf)), info.Size()-off)], off)
		if err != nil {
			return err
		}
		off += int64(n)
	}
	return nil
}

func (s *source) extract(ctx context.Context) error {
	paths := s.cfg.DataPaths
	if len(paths) == 0 {
		paths = []string{s.cfg.DataPath}
	}
	var files []inputFile
	var err error
	if s.progress != nil {
		files = s.progress.files
	} else {
		files, err = inputFiles(ctx, paths)
	}
	if err != nil {
		return err
	}
	slots := make([]readSlot, min(s.cfg.ReadWorkers, len(files)))
	active := make(map[int]*readSlot)
	if len(slots) > 1 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer func() {
			cancel()
			for i := range slots {
				slots[i].stop()
			}
		}()
	}
	for i, file := range files {
		if p := s.progress; p != nil {
			if i < p.start.File {
				continue
			}
			p.current = position{File: i, Offset: file.offset}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		scan := func(r io.Reader) error { return s.scanLP(ctx, r) }
		if len(slots) > 1 {
			// Reserve the current file first. Prefer distinct roots (potential
			// disks), then spend spare slots looking ahead within this directory.
			next := i
			local := i + 1
			for j := range slots {
				slot := &slots[j]
				if slot.done != nil {
					continue
				}
				for next < len(files) && active[next] != nil {
					next = files[next].nextRoot
				}
				if next >= len(files) {
					for local < len(files) && active[local] != nil {
						local++
					}
					if local == len(files) {
						break
					}
					next = local
				}
				active[next] = slot
				slot.start(ctx, files[next], next == i)
			}
			slot := active[i]
			if !file.tsm {
				err = scan(slot.pipe)
			}
			if e := slot.stop(); err == nil {
				err = e
			}
			delete(active, i)
		} else if !file.tsm {
			err = withLP(ctx, file.name, file.offset, scan)
		}
		if file.tsm && err == nil {
			err = s.readTSM(ctx, file.name)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", file.name, err)
		}
		s.files++
	}
	return nil
}
