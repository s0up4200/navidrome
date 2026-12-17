package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

func cutS3Scheme(absPath string) (string, bool) {
	joinedPath := strings.TrimPrefix(filepath.ToSlash(absPath), "./")
	rest, ok := strings.CutPrefix(joinedPath, S3SchemaID+":/")
	if !ok {
		return "", false
	}
	return strings.TrimPrefix(rest, "/"), true
}

func IsLocal(absPath string) bool {
	_, remote := cutS3Scheme(absPath)
	return !remote
}

func CleanLibraryPath(libPath string) string {
	location, remote := cutS3Scheme(libPath)
	if !remote {
		return filepath.Clean(libPath)
	}
	return S3SchemaID + "://" + strings.TrimPrefix(path.Clean("/"+location), "/")
}

func Open(absPath string) (fs.File, error) {
	if IsLocal(absPath) {
		return os.Open(absPath)
	}
	fsys, name, err := remoteParent(absPath)
	if err != nil {
		return nil, err
	}
	return fsys.Open(name)
}

func Stat(absPath string) (fs.FileInfo, error) {
	if IsLocal(absPath) {
		return os.Stat(absPath)
	}
	fsys, name, err := remoteParent(absPath)
	if err != nil {
		return nil, err
	}
	return fs.Stat(fsys, name)
}

func ReadDir(absPath string) ([]fs.DirEntry, error) {
	if IsLocal(absPath) {
		return os.ReadDir(absPath)
	}
	fsys, err := remoteFS(absPath)
	if err != nil {
		return nil, err
	}
	return fs.ReadDir(fsys, ".")
}

func FileURL(absPath string) (url string, release func(), err error) {
	fsys, name, err := remoteParent(absPath)
	if err != nil {
		return "", nil, err
	}
	urlFS, ok := fsys.(URLFS)
	if !ok {
		return "", nil, fmt.Errorf("serving %s: %w", absPath, errors.ErrUnsupported)
	}
	return urlFS.FileURL(name)
}

func OpenForTags(fsys fs.FS, name string) (fs.File, error) {
	if tagFS, ok := fsys.(TagFS); ok {
		return tagFS.OpenForTags(name)
	}
	return fsys.Open(name)
}

func remoteParent(absPath string) (MusicFS, string, error) {
	dir, name := path.Split(filepath.ToSlash(absPath))
	fsys, err := remoteFS(dir)
	return fsys, name, err
}

func remoteFS(absPath string) (MusicFS, error) {
	store, err := For(absPath)
	if err != nil {
		return nil, err
	}
	return store.FS()
}
