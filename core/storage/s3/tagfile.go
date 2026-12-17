package s3

import (
	"context"
	"io"
	"io/fs"
	"slices"

	"golang.org/x/sync/errgroup"
)

const (
	unknownSize = int64(-1)

	tailSize       = 32 << 10
	metadataSlack  = 64 << 10
	maxMetadata    = 16 << 20
	firstTagWindow = 512 << 10
	lastTagWindow  = 1 << 20
	maxTagWindows  = 4
)

type segment struct {
	off  int64
	data []byte
}

func (s segment) end() int64 { return s.off + int64(len(s.data)) }

type tagFile struct {
	bucket  *bucket
	key     string
	version *objectVersion
	head    segment
	tail    segment
	windows []segment
	window  int64
	pos     int64
	readErr error
}

var (
	_ fs.File       = (*tagFile)(nil)
	_ io.ReadSeeker = (*tagFile)(nil)
)

func openTagFile(b *bucket, key string, size int64) (*tagFile, error) {
	f := &tagFile{bucket: b, key: key, window: firstTagWindow}
	var tailVersion *objectVersion
	var group errgroup.Group
	headLength := int64(headSize)
	if size != unknownSize && size <= headSize+tailSize {
		headLength = max(size, 1)
	}
	group.Go(func() error {
		data, version, err := readRange(b, key, byteRange{0, headLength}, "")
		if isEmptyObjectRange(err) {
			version, err = b.head(context.Background(), key)
		}
		f.head, f.version = segment{0, data}, version
		return err
	})
	if size > headLength {
		group.Go(func() error {
			data, version, err := readRange(b, key, byteRange{size - tailSize, tailSize}, "")
			f.tail, tailVersion = segment{size - tailSize, data}, version
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if tailVersion != nil && (tailVersion.etag != f.version.etag || tailVersion.size != size) {
		return nil, errObjectChanged
	}
	return f, nil
}

func (f *tagFile) Stat() (fs.FileInfo, error) { return &f.version.objectInfo, nil }
func (f *tagFile) Close() error               { return nil }

func (f *tagFile) Seek(offset int64, whence int) (int64, error) {
	pos, err := seekPosition(offset, whence, f.pos, f.version.size)
	if err != nil {
		return 0, pathError("seek", f.version.name, err)
	}
	f.pos = pos
	return pos, nil
}

func (f *tagFile) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if f.pos >= f.version.size {
		return 0, io.EOF
	}
	if f.readErr != nil {
		return 0, f.readErr
	}
	n := 0
	for n < len(p) && f.pos < f.version.size {
		s, err := f.segmentAt(f.pos)
		if err != nil {
			f.readErr = pathError("read", f.version.name, err)
			return n, f.readErr
		}
		copied := copy(p[n:], s.data[f.pos-s.off:])
		n += copied
		f.pos += int64(copied)
	}
	return n, nil
}

func (f *tagFile) segmentAt(pos int64) (segment, error) {
	holds := func(s segment) bool { return pos >= s.off && pos < s.end() }
	if holds(f.head) {
		return f.head, nil
	}
	if holds(f.tail) {
		return f.tail, nil
	}
	if i := slices.IndexFunc(f.windows, holds); i >= 0 {
		return f.windows[i], nil
	}
	if tailStart := f.version.size - tailSize; pos >= tailStart {
		s, err := f.fetch(byteRange{max(tailStart, f.head.end()), tailSize})
		f.tail = s
		return s, err
	}

	s, err := f.fetch(f.nextWindow(pos))
	if err != nil {
		return segment{}, err
	}
	f.window = min(f.window*windowGrowth, lastTagWindow)
	if len(f.windows) == maxTagWindows {
		f.windows = slices.Delete(f.windows, 0, 1)
	}
	f.windows = append(f.windows, s)
	return s, nil
}

func (f *tagFile) nextWindow(pos int64) byteRange {
	known := append([]segment{f.head, f.tail}, f.windows...)
	readsForward := slices.ContainsFunc(known, func(s segment) bool { return len(s.data) > 0 && pos == s.end() })
	if readsForward {
		if rest := metadataEnd(f.head.data) - pos; pos == f.head.end() && rest > 0 && rest <= maxMetadata {
			return byteRange{pos, rest + metadataSlack}
		}
		return byteRange{pos, f.window}
	}
	i := slices.IndexFunc(known, func(s segment) bool { return len(s.data) > 0 && pos < s.off && s.off-pos <= headSize })
	if readsBackward := i >= 0; readsBackward {
		start := max(known[i].off-f.window, f.head.end())
		return byteRange{start, known[i].off - start}
	}
	f.window = firstTagWindow
	return byteRange{max(pos-pos%headSize, f.head.end()), f.window}
}

func (f *tagFile) fetch(r byteRange) (segment, error) {
	data, _, err := readRange(f.bucket, f.key, r, f.version.etag)
	return segment{r.off, data}, err
}
