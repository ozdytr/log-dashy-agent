package main

import (
	"bytes"
	"io"
	"log"
	"os"
	"time"
)

// Tailer streams a log file into the Store: it reads the existing content once on
// startup (in bounded chunks so memory stays flat on huge files), then polls for
// appended data. Truncation / rotation (file shrinks) resets the read offset.
type Tailer struct {
	path      string
	store     *Store
	poll      time.Duration
	offset    int64
	leftover  []byte
	onReady   func(loaded int64, dur time.Duration)
	rebuildCh chan rebuildReq
}

type rebuildReq struct{ done chan struct{} }

func NewTailer(path string, store *Store, poll time.Duration) *Tailer {
	return &Tailer{path: path, store: store, poll: poll, rebuildCh: make(chan rebuildReq, 1)}
}

// Rebuild clears all aggregates and replays the whole file from the start, applying the
// store's current exclude set. It blocks until the replay finishes so callers (the API
// handler) can respond once the dashboard data is consistent again.
func (t *Tailer) Rebuild() {
	req := rebuildReq{done: make(chan struct{})}
	t.rebuildCh <- req
	<-req.done
}

const readChunk = 4 << 20 // 4 MiB

// Run does the initial load, fires onReady, then polls forever until ctx-less stop.
func (t *Tailer) Run(stop <-chan struct{}) {
	start := time.Now()
	t.store.SetSilent(true)
	loaded := t.readNew()
	t.store.SetSilent(false)
	if t.onReady != nil {
		t.onReady(loaded, time.Since(start))
	}
	ticker := time.NewTicker(t.poll)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case req := <-t.rebuildCh:
			rstart := time.Now()
			t.store.SetSilent(true)
			t.store.Reset()
			t.offset = 0
			t.leftover = nil
			n := t.readNew()
			t.store.SetSilent(false)
			log.Printf("rebuild: replayed %d records in %s (exclude set applied)", n, time.Since(rstart).Round(time.Millisecond))
			close(req.done)
		case <-ticker.C:
			t.readNew()
		}
	}
}

// readNew reads everything between the current offset and EOF, parsing complete lines
// and carrying any trailing partial line over to the next call. Returns lines parsed.
func (t *Tailer) readNew() int64 {
	fi, err := os.Stat(t.path)
	if err != nil {
		return 0
	}
	size := fi.Size()
	if size < t.offset {
		// truncated or rotated — start over from the top.
		log.Printf("tail: file shrank (%d -> %d), re-reading from start", t.offset, size)
		t.offset = 0
		t.leftover = nil
	}
	if size == t.offset {
		return 0
	}

	f, err := os.Open(t.path)
	if err != nil {
		return 0
	}
	defer f.Close()
	if _, err := f.Seek(t.offset, io.SeekStart); err != nil {
		return 0
	}

	var parsed int64
	buf := make([]byte, readChunk)
	for t.offset < size {
		n, rerr := f.Read(buf)
		if n > 0 {
			t.offset += int64(n)
			parsed += t.consume(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			break
		}
	}
	return parsed
}

// consume appends a chunk to the leftover buffer and parses every complete line.
func (t *Tailer) consume(chunk []byte) int64 {
	data := chunk
	if len(t.leftover) > 0 {
		data = append(t.leftover, chunk...)
	}
	var parsed int64
	for {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			break
		}
		line := data[:i]
		data = data[i+1:]
		if r, ok := ParseLine(line); ok {
			t.store.Add(r)
			parsed++
		}
	}
	// keep the trailing partial line (copy, since chunk buffer is reused)
	t.leftover = append([]byte(nil), data...)
	return parsed
}
