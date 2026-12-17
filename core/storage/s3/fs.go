package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/minio/minio-go/v7"
	"github.com/navidrome/navidrome/conf"
	"github.com/navidrome/navidrome/core/storage"
	"github.com/navidrome/navidrome/core/storage/local"
	"github.com/navidrome/navidrome/model/metadata"
)

type s3Storage struct {
	u url.URL
}

func init() {
	storage.Register(storage.S3SchemaID, func(u url.URL) storage.Storage { return &s3Storage{u: u} })
}

func (s *s3Storage) FS() (storage.MusicFS, error) {
	if s.u.Host == "" {
		return nil, fmt.Errorf("%w: S3 library path must be s3://bucket/optional/prefix", fs.ErrInvalid)
	}
	c, err := getClient(conf.Server().S3)
	if err != nil {
		return nil, err
	}
	root := strings.Trim(path.Clean("/"+s.u.Path), "/")
	return &s3FS{bucket: &bucket{client: c, name: s.u.Host}, root: root}, nil
}

type s3FS struct {
	bucket *bucket
	root   string
}

var (
	_ fs.StatFS       = (*s3FS)(nil)
	_ fs.ReadDirFS    = (*s3FS)(nil)
	_ storage.MusicFS = (*s3FS)(nil)
	_ storage.WalkFS  = (*s3FS)(nil)
	_ storage.TagFS   = (*s3FS)(nil)
	_ storage.URLFS   = (*s3FS)(nil)
)

func (f *s3FS) key(name string) string { return path.Join(f.root, name) }

func (f *s3FS) folderPrefix(name string) string {
	key := f.key(name)
	if key == "" || key == "." {
		return ""
	}
	return key + "/"
}

func (f *s3FS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, pathError("open", name, fs.ErrInvalid)
	}
	if name != "." {
		file, err := openStream(f.bucket, f.key(name))
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, pathError("open", name, err)
		}
	}
	info, err := f.statFolder(name)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	return &folder{info: info, read: func() ([]fs.DirEntry, error) { return f.ReadDir(name) }}, nil
}

func (f *s3FS) Stat(name string) (fs.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, pathError("stat", name, fs.ErrInvalid)
	}
	if name != "." {
		version, err := f.bucket.head(context.Background(), f.key(name))
		if err == nil {
			return &version.objectInfo, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, pathError("stat", name, err)
		}
	}
	info, err := f.statFolder(name)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return info, nil
}

func (f *s3FS) statFolder(name string) (*objectInfo, error) {
	prefix := f.folderPrefix(name)
	for _, err := range f.bucket.list(context.Background(), minio.ListObjectsOptions{Prefix: prefix, Recursive: true, MaxKeys: 1}) {
		if err != nil {
			return nil, err
		}
		return newDirInfo(path.Base(name)), nil
	}
	if prefix == "" {
		return newDirInfo(name), nil
	}
	return nil, fs.ErrNotExist
}

func (f *s3FS) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, pathError("readdir", name, fs.ErrInvalid)
	}
	prefix := f.folderPrefix(name)
	tree := newTree()
	for object, err := range f.bucket.list(context.Background(), minio.ListObjectsOptions{Prefix: prefix}) {
		if err != nil {
			return nil, pathError("readdir", name, err)
		}
		rel := strings.TrimPrefix(object.Key, prefix)
		if child, isFolder := strings.CutSuffix(rel, "/"); isFolder {
			tree.addFolder(child)
			continue
		}
		tree.addFile(rel, newListedObject(object).objectInfo)
	}
	entries := tree.sorted()["."]
	if len(entries) == 0 {
		if _, err := f.statFolder(name); err != nil {
			return nil, pathError("readdir", name, err)
		}
	}
	return entries, nil
}

func (f *s3FS) OpenForTags(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, pathError("open", name, fs.ErrInvalid)
	}
	file, err := openTagFile(f.bucket, f.key(name), unknownSize)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	return file, nil
}

func (f *s3FS) FileURL(name string) (string, func(), error) {
	if !fs.ValidPath(name) {
		return "", nil, pathError("open", name, fs.ErrInvalid)
	}
	file, err := openStream(f.bucket, f.key(name))
	if err != nil {
		return "", nil, pathError("open", name, err)
	}
	return loopback.publish(file)
}

func (f *s3FS) ReadTags(names ...string) (map[string]metadata.Info, error) {
	return f.readTags(names, func(string) int64 { return unknownSize })
}

func (f *s3FS) readTags(names []string, sizeOf func(name string) int64) (map[string]metadata.Info, error) {
	var (
		wg     sync.WaitGroup
		lock   sync.Mutex
		errs   []error
		result = make(map[string]metadata.Info, len(names))
	)
	for _, name := range names {
		f.bucket.tagReads <- struct{}{}
		wg.Go(func() {
			defer func() { <-f.bucket.tagReads }()
			info, ok, err := f.readFileTags(name, sizeOf(name))
			lock.Lock()
			defer lock.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("reading tags of %s: %w", name, err))
			} else if ok {
				result[name] = info
			}
		})
	}
	wg.Wait()
	return result, errors.Join(errs...)
}

func (f *s3FS) readFileTags(name string, size int64) (metadata.Info, bool, error) {
	file, err := openTagFile(f.bucket, f.key(name), size)
	if err != nil {
		return metadata.Info{}, false, err
	}
	parsed, err := local.NewExtractor(singleFileFS{name: name, file: file}, "").Parse(name)
	if err = errors.Join(err, file.readErr); err != nil {
		return metadata.Info{}, false, err
	}
	info, ok := parsed[name]
	if info.FileInfo == nil {
		info.FileInfo = &file.version.objectInfo
	}
	return info, ok, nil
}

type singleFileFS struct {
	name string
	file fs.File
}

func (f singleFileFS) Open(name string) (fs.File, error) {
	if name != f.name {
		return nil, pathError("open", name, fs.ErrNotExist)
	}
	return f.file, nil
}

type folder struct {
	info    *objectInfo
	read    func() ([]fs.DirEntry, error)
	entries []fs.DirEntry
	loaded  bool
}

var _ fs.ReadDirFile = (*folder)(nil)

func (d *folder) Stat() (fs.FileInfo, error) { return d.info, nil }
func (d *folder) Close() error               { return nil }
func (d *folder) Read([]byte) (int, error) {
	return 0, pathError("read", d.info.name, errors.New("is a directory"))
}

func (d *folder) ReadDir(n int) ([]fs.DirEntry, error) {
	if !d.loaded {
		entries, err := d.read()
		if err != nil {
			return nil, err
		}
		d.entries, d.loaded = entries, true
	}
	if n <= 0 {
		entries := d.entries
		d.entries = nil
		return entries, nil
	}
	if len(d.entries) == 0 {
		return nil, io.EOF
	}
	n = min(n, len(d.entries))
	entries := d.entries[:n:n]
	d.entries = d.entries[n:]
	return entries, nil
}

func pathError(op, name string, err error) error {
	return &fs.PathError{Op: op, Path: name, Err: err}
}
