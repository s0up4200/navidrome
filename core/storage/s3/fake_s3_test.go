package s3

import (
	"bytes"
	"cmp"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/navidrome/navidrome/conf"
	. "github.com/onsi/ginkgo/v2"
)

const testBucket = "music"

type fakeObject struct {
	data    []byte
	modTime time.Time
}

func (o fakeObject) etag() string {
	sum := md5.Sum(o.data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

type fakeS3 struct {
	lock     sync.Mutex
	objects  map[string]fakeObject
	requests []string
	latency  time.Duration
	unsorted bool

	intercept func(w http.ResponseWriter, r *http.Request, key string) bool
}

func newFakeS3() (*fakeS3, conf.S3Options) {
	f := &fakeS3{objects: map[string]fakeObject{}}
	server := httptest.NewServer(f)
	DeferCleanup(server.Close)
	return f, conf.S3Options{
		Endpoint: server.URL, Region: "us-east-1", AccessKey: "key", SecretKey: "secret", ScannerConcurrency: 8,
	}
}

var fakeModTime = time.Date(2024, 5, 6, 7, 8, 9, 123_000_000, time.UTC)

func (f *fakeS3) put(key string, data []byte) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.objects[key] = fakeObject{data: data, modTime: fakeModTime}
}

func (f *fakeS3) takeRequests() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	requests := f.requests
	f.requests = nil
	return requests
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	time.Sleep(f.latency)
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	f.lock.Lock()
	if key == "" {
		q := r.URL.Query()
		f.requests = append(f.requests, fmt.Sprintf("LIST prefix=%s delimiter=%s", q.Get("prefix"), q.Get("delimiter")))
	} else {
		f.requests = append(f.requests, strings.TrimSpace(fmt.Sprintf("%s %s %s", r.Method, key, r.Header.Get("Range"))))
	}
	object, found := f.objects[key]
	f.lock.Unlock()

	if f.intercept != nil && f.intercept(w, r, key) {
		return
	}
	if bucket != testBucket {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	if key == "" {
		f.list(w, r.URL.Query())
		return
	}
	if !found {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey")
		return
	}
	w.Header().Set("ETag", object.etag())
	w.Header().Set("Content-Type", "binary/octet-stream")
	if len(object.data) == 0 && r.Header.Get("Range") != "" {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
		return
	}
	http.ServeContent(w, r, "", object.modTime, bytes.NewReader(object.data))
}

type listedContent struct {
	Key          string
	LastModified string
	ETag         string
	Size         int
}

type listedPrefix struct{ Prefix string }

type listResponse struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	IsTruncated           bool
	NextContinuationToken string
	Contents              []listedContent
	CommonPrefixes        []listedPrefix
}

func (f *fakeS3) list(w http.ResponseWriter, q url.Values) {
	f.lock.Lock()
	defer f.lock.Unlock()
	maxKeys, err := strconv.Atoi(q.Get("max-keys"))
	if err != nil || maxKeys == 0 {
		maxKeys = 1000
	}
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	after := cmp.Or(q.Get("continuation-token"), q.Get("start-after"))
	keys := slices.Sorted(maps.Keys(f.objects))
	if f.unsorted {
		slices.Reverse(keys)
	}

	skipping := f.unsorted && q.Get("continuation-token") != ""
	var response listResponse
	var last string
	for _, key := range keys {
		if f.unsorted {
			if skipping {
				skipping = key != after
				continue
			}
		} else if key <= after {
			continue
		}
		rest, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		folder, _, nested := strings.Cut(rest, "/")
		group := prefix + folder + "/"
		if delimiter != "" && nested && (group == after || len(response.CommonPrefixes) > 0 && response.CommonPrefixes[len(response.CommonPrefixes)-1].Prefix == group) {
			continue
		}
		if delimiter != "" && nested && strings.HasPrefix(after, group) {
			continue
		}
		if len(response.Contents)+len(response.CommonPrefixes) == maxKeys {
			response.IsTruncated, response.NextContinuationToken = true, last
			break
		}
		last = key
		if delimiter != "" && nested {
			last = group
			response.CommonPrefixes = append(response.CommonPrefixes, listedPrefix{group})
			continue
		}
		object := f.objects[key]
		response.Contents = append(response.Contents, listedContent{
			Key: key, LastModified: object.modTime.Format("2006-01-02T15:04:05.000Z"), ETag: object.etag(), Size: len(object.data),
		})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

func writeS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", code, code)
}
