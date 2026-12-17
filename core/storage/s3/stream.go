package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"

	"github.com/navidrome/navidrome/log"
)

const (
	headSize          = 64 << 10
	firstStreamWindow = 512 << 10
	lastStreamWindow  = 8 << 20
	windowGrowth      = 4

	maxResumes = 4
)

var (
	stallTimeout    = 30 * time.Second
	firstResumeWait = 100 * time.Millisecond
)

type stream struct {
	bucket  *bucket
	key     string
	version *objectVersion
	head    []byte
	pos     int64

	body    io.ReadCloser
	bodyPos int64
	bodyEnd int64
	window  int64
	closed  bool
}

var (
	_ fs.File       = (*stream)(nil)
	_ io.ReadSeeker = (*stream)(nil)
)

func openStream(b *bucket, key string) (*stream, error) {
	head, version, err := readRange(b, key, byteRange{0, headSize}, "")
	if isEmptyObjectRange(err) {
		version, err = b.head(context.Background(), key)
	}
	if err != nil {
		return nil, err
	}
	return &stream{bucket: b, key: key, version: version, head: head, window: firstStreamWindow}, nil
}

func (s *stream) reopen() *stream {
	return &stream{bucket: s.bucket, key: s.key, version: s.version, head: s.head, window: firstStreamWindow}
}

func (s *stream) Stat() (fs.FileInfo, error) { return &s.version.objectInfo, nil }

func (s *stream) Seek(offset int64, whence int) (int64, error) {
	pos, err := seekPosition(offset, whence, s.pos, s.version.size)
	if err != nil {
		return 0, pathError("seek", s.version.name, err)
	}
	s.pos = pos
	return pos, nil
}

func (s *stream) Read(p []byte) (int, error) {
	if s.closed {
		return 0, pathError("read", s.version.name, fs.ErrClosed)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if s.pos >= s.version.size {
		return 0, io.EOF
	}
	if s.pos < int64(len(s.head)) {
		n := copy(p, s.head[s.pos:])
		s.pos += int64(n)
		return n, nil
	}
	n, err := s.readBody(p)
	s.pos += int64(n)
	if err != nil {
		log.Warn("S3: Could not read the rest of the file", "key", s.key, "offset", s.pos, "size", s.version.size, err)
		return n, pathError("read", s.version.name, err)
	}
	return n, nil
}

func (s *stream) readBody(p []byte) (int, error) {
	var lastErr error
	for attempt := range maxResumes + 1 {
		if attempt > 0 {
			log.Debug("S3: Resuming interrupted read", "key", s.key, "offset", s.pos, "attempt", attempt, lastErr)
			time.Sleep(firstResumeWait << (attempt - 1))
		}
		if err := s.seekBody(); err != nil {
			return 0, err
		}
		body := s.body
		stalled := time.AfterFunc(stallTimeout, func() { body.Close() })
		n, err := body.Read(p)
		stalled.Stop()
		s.bodyPos += int64(n)
		if n > 0 {
			return n, nil
		}
		s.closeBody()
		lastErr = err
	}
	return 0, fmt.Errorf("giving up after %d retries: %w", maxResumes, lastErr)
}

func (s *stream) seekBody() error {
	if s.body != nil && s.bodyPos == s.pos && s.bodyPos < s.bodyEnd {
		return nil
	}
	switch {
	case s.bodyPos != s.pos:
		s.window = firstStreamWindow
	case s.bodyPos == s.bodyEnd:
		s.window *= windowGrowth
	}
	s.closeBody()

	r := byteRange{s.pos, s.window}
	if s.window > lastStreamWindow || s.pos+s.window >= s.version.size {
		r.n = toEnd
	}
	body, version, err := s.bucket.get(context.Background(), s.key, r)
	if err != nil {
		return err
	}
	if version.etag != s.version.etag || version.size != s.version.size {
		body.Close()
		return errObjectChanged
	}
	s.body, s.bodyPos, s.bodyEnd = body, s.pos, s.version.size
	if r.n != toEnd {
		s.bodyEnd = s.pos + r.n
	}
	return nil
}

func (s *stream) closeBody() {
	if s.body != nil {
		s.body.Close()
		s.body = nil
	}
}

func (s *stream) Close() error {
	s.closed = true
	s.closeBody()
	return nil
}

func readRange(b *bucket, key string, r byteRange, etag string) ([]byte, *objectVersion, error) {
	var lastErr error
	for attempt := range maxResumes + 1 {
		if attempt > 0 {
			time.Sleep(firstResumeWait << (attempt - 1))
		}
		data, version, err := readRangeOnce(b, key, r, etag)
		if err == nil {
			return data, version, nil
		}
		if !errors.Is(err, errInterrupted) {
			return nil, nil, err
		}
		lastErr = err
	}
	return nil, nil, lastErr
}

var errInterrupted = errors.New("S3 response was interrupted")

func readRangeOnce(b *bucket, key string, r byteRange, etag string) ([]byte, *objectVersion, error) {
	body, version, err := b.get(context.Background(), key, r)
	if err != nil {
		return nil, nil, err
	}
	defer body.Close()
	if etag != "" && version.etag != etag {
		return nil, nil, errObjectChanged
	}
	stalled := time.AfterFunc(stallTimeout, func() { body.Close() })
	defer stalled.Stop()
	data := make([]byte, min(r.n, max(version.size-r.off, 0)))
	if _, err := io.ReadFull(body, data); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errInterrupted, err)
	}
	return data, version, nil
}

func seekPosition(offset int64, whence int, current, size int64) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += current
	case io.SeekEnd:
		offset += size
	case io.SeekStart:
	default:
		return 0, fs.ErrInvalid
	}
	if offset < 0 {
		return 0, fs.ErrInvalid
	}
	return offset, nil
}
