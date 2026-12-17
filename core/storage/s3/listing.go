package s3

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/navidrome/navidrome/log"
	"golang.org/x/sync/errgroup"
)

const (
	listPageSize       = 1000
	listShards         = 8
	maxBoundaryDescent = 8
)

type listedObject struct {
	key string
	objectInfo
}

var errListingNotSorted = errors.New("S3 listing is not in key order")

func (b *bucket) listTree(ctx context.Context, prefix string) ([]listedObject, error) {
	firstPage, err := b.listRange(ctx, prefix, "", "", listPageSize)
	if err != nil && !errors.Is(err, errListingNotSorted) {
		return nil, err
	}
	if err == nil && len(firstPage) < listPageSize {
		return firstPage, nil
	}
	if err == nil {
		var rest []listedObject
		rest, err = b.listSharded(ctx, prefix, firstPage[len(firstPage)-1].key)
		if err == nil {
			return append(firstPage, rest...), nil
		}
	}
	if !errors.Is(err, errListingNotSorted) {
		return nil, err
	}
	log.Debug(ctx, "S3: Server does not support sorted listings, reading them sequentially", "bucket", b.name, "prefix", prefix)
	return b.listUnsorted(ctx, prefix)
}

func (b *bucket) listSharded(ctx context.Context, prefix, after string) ([]listedObject, error) {
	boundaries, err := b.shardBoundaries(ctx, prefix, after)
	if err != nil {
		return nil, err
	}
	starts := append([]string{after}, boundaries...)
	shards := make([][]listedObject, len(starts))
	group, ctx := errgroup.WithContext(ctx)
	for i, start := range starts {
		var end string
		if i+1 < len(starts) {
			end = starts[i+1]
		}
		group.Go(func() error {
			var err error
			shards[i], err = b.listRange(ctx, prefix, start, end, 0)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return slices.Concat(shards...), nil
}

func (b *bucket) shardBoundaries(ctx context.Context, prefix, after string) ([]string, error) {
	var folders []string
	for range maxBoundaryDescent {
		folders = folders[:0]
		for object, err := range b.list(ctx, minio.ListObjectsOptions{Prefix: prefix}) {
			if err != nil {
				return nil, fmt.Errorf("listing folders of s3://%s/%s: %w", b.name, prefix, err)
			}
			if isFolderKey(object.Key) && object.Key != prefix {
				folders = append(folders, object.Key)
			}
		}
		if len(folders) != 1 {
			break
		}
		prefix = folders[0]
	}
	slices.Sort(folders)
	folders = slices.DeleteFunc(folders, func(folder string) bool { return folder <= after })
	shards := min(listShards, len(folders)+1)
	boundaries := make([]string, 0, shards)
	for i := 1; i < shards; i++ {
		boundaries = append(boundaries, folders[i*len(folders)/shards])
	}
	return boundaries, nil
}

func (b *bucket) listRange(ctx context.Context, prefix, after, end string, limit int) ([]listedObject, error) {
	var objects []listedObject
	previous := after
	seen := 0
	for object, err := range b.list(ctx, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, StartAfter: after}) {
		if err != nil {
			return nil, fmt.Errorf("listing s3://%s/%s: %w", b.name, prefix, err)
		}
		if previous != "" && object.Key <= previous {
			return nil, errListingNotSorted
		}
		if end != "" && object.Key > end {
			break
		}
		previous = object.Key
		objects = append(objects, newListedObject(object))
		if seen++; seen == limit {
			break
		}
	}
	return objects, nil
}

func (b *bucket) listUnsorted(ctx context.Context, prefix string) ([]listedObject, error) {
	var objects []listedObject
	for object, err := range b.list(ctx, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if err != nil {
			return nil, fmt.Errorf("listing s3://%s/%s: %w", b.name, prefix, err)
		}
		objects = append(objects, newListedObject(object))
	}
	return objects, nil
}

func newListedObject(object minio.ObjectInfo) listedObject {
	return listedObject{
		key:     object.Key,
		size:    object.Size,
		modTime: comparableModTime(object.LastModified),
	}
}

func isFolderKey(key string) bool { return strings.HasSuffix(key, "/") }
