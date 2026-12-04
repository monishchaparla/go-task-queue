package logstore

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	opPut = "put"
	opDel = "del"
	opSeq = "seq" // id: next job id to assign; written first in every snapshot
)

// record is one log entry: the full new value of a job, or its deletion.
type record struct {
	Op  string `json:"op"`
	Job *job   `json:"job,omitempty"`
	ID  int64  `json:"id,omitempty"`
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// maxRecord bounds a frame length read from disk so a corrupt length cannot
// trigger a huge allocation. Payloads are limited far below this by the API.
const maxRecord = 64 << 20

// wal is a directory of numbered segment files. Frame layout:
// uint32 little-endian payload length | uint32 CRC32C of payload | JSON payload.
type wal struct {
	dir          string
	sync         SyncPolicy
	segmentBytes int64
	seq          uint64   // number of the active segment
	f            *os.File // active segment, opened for append
	size         int64
	buf          []byte
}

func segName(seq uint64) string { return fmt.Sprintf("%016d.log", seq) }

func listSegments(dir string) ([]uint64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, e := range ents {
		var seq uint64
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".log") {
			if _, err := fmt.Sscanf(e.Name(), "%016d.log", &seq); err == nil {
				seqs = append(seqs, seq)
			}
		}
	}
	sort.Slice(seqs, func(a, b int) bool { return seqs[a] < seqs[b] })
	return seqs, nil
}

// openWAL replays every segment in order through apply. A damaged record at
// the tail of the last segment is a torn write from a crash: the segment is
// truncated there. Damage anywhere else is reported as corruption.
func openWAL(dir string, sync SyncPolicy, segmentBytes int64, apply func(record)) (*wal, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	seqs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	for i, seq := range seqs {
		path := filepath.Join(dir, segName(seq))
		good, err := replaySegment(path, apply)
		if err != nil {
			if i != len(seqs)-1 {
				return nil, fmt.Errorf("logstore: corrupt segment %s at offset %d: %w", path, good, err)
			}
			if err := os.Truncate(path, good); err != nil {
				return nil, fmt.Errorf("logstore: truncate torn tail: %w", err)
			}
		}
	}
	w := &wal{dir: dir, sync: sync, segmentBytes: segmentBytes}
	if len(seqs) > 0 {
		w.seq = seqs[len(seqs)-1]
	}
	return w, nil
}

// errTorn marks an incomplete or checksum-failing frame.
var errTorn = errors.New("torn or corrupt record")

// replaySegment applies every intact frame and returns the offset after the
// last one. err is non-nil if the file ends in a damaged frame.
func replaySegment(path string, apply func(record)) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				return off, nil
			}
			return off, errTorn
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n > maxRecord {
			return off, errTorn
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return off, errTorn
		}
		if crc32.Checksum(payload, crcTable) != sum {
			return off, errTorn
		}
		var rec record
		if err := json.Unmarshal(payload, &rec); err != nil || (rec.Op == opPut && rec.Job == nil) ||
			(rec.Op != opPut && rec.Op != opDel && rec.Op != opSeq) {
			return off, errTorn
		}
		apply(rec)
		off += int64(len(hdr)) + int64(n)
	}
}

// append writes recs as one batch and fsyncs once if the policy says so.
func (w *wal) append(recs []record) error {
	if w.f == nil {
		return errors.New("logstore: closed")
	}
	w.buf = w.buf[:0]
	for _, rec := range recs {
		payload, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		var hdr [8]byte
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
		binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
		w.buf = append(w.buf, hdr[:]...)
		w.buf = append(w.buf, payload...)
	}
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	if err != nil {
		return err
	}
	if w.sync == SyncAlways {
		return w.f.Sync()
	}
	return nil
}

func (w *wal) needsCompaction() bool { return w.size > w.segmentBytes }

// compact writes the live state to a new segment, makes it durable, switches
// appends to it, and only then deletes the older segments. A crash at any
// point leaves either the old segments or the complete new one (replaying
// both is harmless: later records win).
func (w *wal) compact(live []record) error {
	next := w.seq + 1
	path := filepath.Join(w.dir, segName(next))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	old := w.f
	w.f, w.size = f, 0
	// Write in chunks so a large snapshot does not need one huge buffer.
	const chunk = 1024
	for i := 0; i < len(live); i += chunk {
		saved := w.sync
		w.sync = SyncNone
		err := w.append(live[i:min(i+chunk, len(live))])
		w.sync = saved
		if err != nil {
			w.f = old
			f.Close()
			os.Remove(path)
			return err
		}
	}
	if err := f.Sync(); err != nil {
		w.f = old
		f.Close()
		os.Remove(path)
		return err
	}
	syncDir(w.dir)
	if old != nil {
		old.Close()
	}
	prev, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	w.seq = next
	for _, seq := range prev {
		if seq < next {
			if err := os.Remove(filepath.Join(w.dir, segName(seq))); err != nil {
				return err
			}
		}
	}
	syncDir(w.dir)
	return nil
}

// syncDir makes file creation and removal durable where the OS supports
// fsync on directories (not Windows, where it is a no-op).
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}

func (w *wal) close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Sync()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	w.f = nil
	return err
}
