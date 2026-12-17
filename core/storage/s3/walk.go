package s3

import (
	"cmp"
	"context"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/navidrome/navidrome/core/storage"
	"github.com/navidrome/navidrome/log"
	"github.com/navidrome/navidrome/model/metadata"
)

type tree map[string][]fs.DirEntry

func newTree() tree { return tree{".": nil} }

func (t tree) addFolder(name string) {
	if _, exists := t[name]; exists || !fs.ValidPath(name) {
		return
	}
	t[name] = nil
	parent := path.Dir(name)
	t.addFolder(parent)
	t[parent] = append(t[parent], newDirInfo(strings.Clone(path.Base(name))))
}

func (t tree) addFile(name string, info objectInfo) bool {
	if !fs.ValidPath(name) {
		return false
	}
	folder := path.Dir(name)
	t.addFolder(folder)
	info.name = strings.Clone(path.Base(name))
	t[folder] = append(t[folder], &info)
	return true
}

func (t tree) sorted() tree {
	for _, entries := range t {
		slices.SortFunc(entries, func(a, b fs.DirEntry) int { return cmp.Compare(a.Name(), b.Name()) })
	}
	return t
}

func (t tree) find(name string) *objectInfo {
	if _, isFolder := t[name]; isFolder {
		return newDirInfo(path.Base(name))
	}
	siblings := t[path.Dir(name)]
	i, found := slices.BinarySearchFunc(siblings, path.Base(name), func(e fs.DirEntry, name string) int {
		return cmp.Compare(e.Name(), name)
	})
	if !found {
		return nil
	}
	return siblings[i].(*objectInfo)
}

type walkFS struct {
	*s3FS
	tree    tree
	folders []string
}

var (
	_ fs.StatFS       = (*walkFS)(nil)
	_ fs.ReadDirFS    = (*walkFS)(nil)
	_ storage.MusicFS = (*walkFS)(nil)
)

func (f *s3FS) ForWalk(ctx context.Context, folders ...string) (storage.MusicFS, error) {
	started := time.Now()
	walk := &walkFS{s3FS: f, tree: newTree(), folders: outermostFolders(folders)}
	rootPrefix := f.folderPrefix(".")
	var files, skipped int
	for _, folder := range walk.folders {
		objects, err := f.bucket.listTree(ctx, f.folderPrefix(folder))
		if err != nil {
			return nil, err
		}
		if len(objects) == 0 && folder == "." && rootPrefix != "" {
			return nil, fmt.Errorf("%w: s3://%s/%s", fs.ErrNotExist, f.bucket.name, rootPrefix)
		}
		for _, object := range objects {
			if isFolderKey(object.key) {
				continue
			}
			if walk.tree.addFile(strings.TrimPrefix(object.key, rootPrefix), object.objectInfo) {
				files++
			} else {
				skipped++
			}
		}
	}
	walk.tree.sorted()
	if skipped > 0 {
		log.Warn(ctx, "S3: Ignored objects whose key is not a valid file path", "bucket", f.bucket.name, "prefix", rootPrefix, "count", skipped)
	}
	log.Debug(ctx, "S3: Listed library", "bucket", f.bucket.name, "prefix", rootPrefix, "targets", walk.folders,
		"files", files, "folders", len(walk.tree), "elapsed", time.Since(started))
	return walk, nil
}

func outermostFolders(folders []string) []string {
	if len(folders) == 0 {
		return []string{"."}
	}
	cleaned := make([]string, len(folders))
	for i, folder := range folders {
		cleaned[i] = path.Clean(folder)
	}
	slices.Sort(cleaned)
	cleaned = slices.Compact(cleaned)
	return slices.DeleteFunc(slices.Clone(cleaned), func(folder string) bool {
		return slices.ContainsFunc(cleaned, func(other string) bool { return other != folder && contains(other, folder) })
	})
}

func contains(folder, name string) bool {
	return folder == "." || name == folder || strings.HasPrefix(name, folder+"/")
}

func (w *walkFS) wasListed(name string) bool {
	return slices.ContainsFunc(w.folders, func(folder string) bool { return contains(folder, name) })
}

func (w *walkFS) Stat(name string) (fs.FileInfo, error) {
	if !fs.ValidPath(name) || !w.wasListed(name) {
		return w.s3FS.Stat(name)
	}
	info := w.tree.find(name)
	if info == nil {
		return nil, pathError("stat", name, fs.ErrNotExist)
	}
	return info, nil
}

func (w *walkFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) || !w.wasListed(name) {
		return w.s3FS.ReadDir(name)
	}
	info := w.tree.find(name)
	if info == nil || !info.isDir {
		return nil, pathError("readdir", name, fs.ErrNotExist)
	}
	return w.tree[name], nil
}

func (w *walkFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) || !w.wasListed(name) {
		return w.s3FS.Open(name)
	}
	info := w.tree.find(name)
	if info == nil {
		return nil, pathError("open", name, fs.ErrNotExist)
	}
	if !info.isDir {
		return w.s3FS.Open(name)
	}
	return &folder{info: info, read: func() ([]fs.DirEntry, error) { return w.ReadDir(name) }}, nil
}

func (w *walkFS) ReadTags(names ...string) (map[string]metadata.Info, error) {
	return w.readTags(names, func(name string) int64 {
		if info := w.tree.find(name); info != nil {
			return info.size
		}
		return unknownSize
	})
}
