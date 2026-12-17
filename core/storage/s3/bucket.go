package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/navidrome/navidrome/conf"
	"github.com/navidrome/navidrome/consts"
)

const (
	defaultEndpoint       = "https://s3.amazonaws.com"
	maxRequestRetries     = 5
	idleConnsForStreaming = 32
	metadataHeaderTimeout = 30 * time.Second
	iamTimeout            = 5 * time.Second
)

type client struct {
	minio.Core
	tagReads chan struct{}
}

var (
	sharedClient        *client
	sharedClientOptions conf.S3Options
	sharedClientLock    sync.Mutex
)

func getClient(opts conf.S3Options) (*client, error) {
	sharedClientLock.Lock()
	defer sharedClientLock.Unlock()
	if sharedClient != nil && sharedClientOptions == opts {
		return sharedClient, nil
	}
	c, err := newClient(opts)
	if err != nil {
		return nil, err
	}
	sharedClient, sharedClientOptions = c, opts
	return c, nil
}

func newClient(opts conf.S3Options) (*client, error) {
	endpoint := opts.Endpoint
	if endpoint == "" {
		endpoint = defaultEndpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parsing S3.Endpoint: %w", err)
	}
	concurrency := opts.ScannerConcurrency
	if concurrency < 1 {
		concurrency = consts.DefaultS3ScannerConcurrency
	}

	secure := u.Scheme == "https"
	transport, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, fmt.Errorf("creating S3 transport: %w", err)
	}
	transport.MaxIdleConnsPerHost = 2*concurrency + idleConnsForStreaming
	transport.MaxIdleConns = transport.MaxIdleConnsPerHost
	transport.ResponseHeaderTimeout = metadataHeaderTimeout

	core, err := minio.NewCore(u.Host, &minio.Options{
		Creds:        newCredentials(opts),
		Secure:       secure,
		Transport:    transport,
		Region:       opts.Region,
		BucketLookup: bucketLookup(opts.AddressingStyle),
		MaxRetries:   maxRequestRetries,
	})
	if err != nil {
		return nil, fmt.Errorf("creating S3 client: %w", err)
	}
	return &client{Core: *core, tagReads: make(chan struct{}, concurrency)}, nil
}

func newCredentials(opts conf.S3Options) *credentials.Credentials {
	if opts.AccessKey != "" {
		return credentials.NewStaticV4(opts.AccessKey, opts.SecretKey, opts.SessionToken)
	}
	return credentials.NewChainCredentials([]credentials.Provider{
		&credentials.EnvAWS{},
		&credentials.FileAWSCredentials{},
		&credentials.IAM{Client: &http.Client{Timeout: iamTimeout}, Region: opts.Region},
	})
}

func bucketLookup(style string) minio.BucketLookupType {
	switch style {
	case consts.S3AddressingPath:
		return minio.BucketLookupPath
	case consts.S3AddressingVirtual:
		return minio.BucketLookupDNS
	default:
		return minio.BucketLookupAuto
	}
}

type objectInfo struct {
	name    string
	size    int64
	modTime time.Time
	isDir   bool
}

func (o *objectInfo) Name() string               { return o.name }
func (o *objectInfo) Size() int64                { return o.size }
func (o *objectInfo) ModTime() time.Time         { return o.modTime }
func (o *objectInfo) BirthTime() time.Time       { return o.modTime }
func (o *objectInfo) IsDir() bool                { return o.isDir }
func (o *objectInfo) Type() fs.FileMode          { return o.Mode().Type() }
func (o *objectInfo) Info() (fs.FileInfo, error) { return o, nil }
func (o *objectInfo) Sys() any                   { return nil }
func (o *objectInfo) Mode() fs.FileMode {
	if o.isDir {
		return fs.ModeDir | 0o555
	}
	return 0o444
}

func newDirInfo(name string) *objectInfo { return &objectInfo{name: name, isDir: true} }

func comparableModTime(t time.Time) time.Time { return t.Truncate(time.Second) }

type bucket struct {
	*client
	name string
}

type byteRange struct {
	off, n int64
}

const toEnd = int64(-1)

func (r byteRange) header() string {
	if r.n == toEnd {
		return fmt.Sprintf("bytes=%d-", r.off)
	}
	return fmt.Sprintf("bytes=%d-%d", r.off, r.off+r.n-1)
}

type objectVersion struct {
	objectInfo
	etag string
}

var errObjectChanged = errors.New("object changed while it was being read")

func (b *bucket) get(ctx context.Context, key string, r byteRange) (io.ReadCloser, *objectVersion, error) {
	opts := minio.GetObjectOptions{}
	opts.Set("Range", r.header())
	body, info, header, err := b.GetObject(ctx, b.name, key, opts)
	if err != nil {
		return nil, nil, toFSError(err)
	}
	size := info.Size
	if contentRange := header.Get("Content-Range"); contentRange != "" {
		_, total, _ := strings.Cut(contentRange, "/")
		if size, err = strconv.ParseInt(total, 10, 64); err != nil {
			body.Close()
			return nil, nil, fmt.Errorf("parsing Content-Range %q: %w", contentRange, err)
		}
	} else if r.off > 0 {
		body.Close()
		return nil, nil, fmt.Errorf("range requests are not supported by the S3 server: %w", errors.ErrUnsupported)
	}
	return body, newObjectVersion(key, size, info), nil
}

func (b *bucket) head(ctx context.Context, key string) (*objectVersion, error) {
	info, err := b.StatObject(ctx, b.name, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, toFSError(err)
	}
	return newObjectVersion(key, info.Size, info), nil
}

func newObjectVersion(key string, size int64, info minio.ObjectInfo) *objectVersion {
	return &objectVersion{
		name:    path.Base(key),
		size:    size,
		modTime: comparableModTime(info.LastModified),
		etag:    info.ETag,
	}
}

func (b *bucket) list(ctx context.Context, opts minio.ListObjectsOptions) iter.Seq2[minio.ObjectInfo, error] {
	return func(yield func(minio.ObjectInfo, error) bool) {
		opts.FetchOwner = new(false)
		for object := range b.ListObjectsIter(ctx, b.name, opts) {
			if object.Err != nil {
				yield(object, toFSError(object.Err))
				return
			}
			if !yield(object, nil) {
				return
			}
		}
		if err := ctx.Err(); err != nil {
			yield(minio.ObjectInfo{}, err)
		}
	}
}

func isEmptyObjectRange(err error) bool {
	response, ok := errors.AsType[minio.ErrorResponse](err)
	return ok && response.StatusCode == http.StatusRequestedRangeNotSatisfiable
}

func toFSError(err error) error {
	response, ok := errors.AsType[minio.ErrorResponse](err)
	if !ok {
		return err
	}
	switch response.StatusCode {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %w", fs.ErrNotExist, err)
	case http.StatusForbidden, http.StatusUnauthorized:
		return fmt.Errorf("%w: %w", fs.ErrPermission, err)
	default:
		return err
	}
}
