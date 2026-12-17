package s3

import (
	"context"
	"fmt"
	"io/fs"
	"net/http"

	"github.com/minio/minio-go/v7"
	"github.com/navidrome/navidrome/conf"
	"github.com/navidrome/navidrome/core/storage"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("ForWalk", func() {
	var server *fakeS3

	BeforeEach(func() {
		var opts conf.S3Options
		server, opts = newFakeS3()
		conf.Update(func(c *conf.Options) { c.S3 = opts })
	})

	forWalk := func(ctx context.Context, path string, folders ...string) (storage.MusicFS, error) {
		return openLibrary(path).(storage.WalkFS).ForWalk(ctx, folders...)
	}

	filesIn := func(fsys fs.FS, root string) []string {
		GinkgoHelper()
		var files []string
		Expect(fs.WalkDir(fsys, root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				files = append(files, path)
			}
			return err
		})).To(Succeed())
		return files
	}

	putLibrary := func(artists, tracks int) []string {
		var files []string
		for a := range artists {
			for t := range tracks {
				name := fmt.Sprintf("Artist %03d/Album/%03d.mp3", a, t)
				server.put("lib/"+name, []byte("x"))
				files = append(files, name)
			}
		}
		return files
	}

	It("walks a small library with a single request", func() {
		expected := putLibrary(5, 10)
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib")
		Expect(err).ToNot(HaveOccurred())

		Expect(filesIn(fsys, ".")).To(Equal(expected))
		_, err = fs.Stat(fsys, "Artist 001/.ndignore")
		Expect(err).To(MatchError(fs.ErrNotExist))

		Expect(server.takeRequests()).To(HaveLen(1))
	})

	It("lists every file of a library that needs several shards", func() {
		expected := putLibrary(130, 41)
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib")
		Expect(err).ToNot(HaveOccurred())

		Expect(filesIn(fsys, ".")).To(Equal(expected))
		Expect(len(server.takeRequests())).To(BeNumerically(">", listShards))
	})

	It("lists every file when the server ignores the key order", func() {
		expected := putLibrary(130, 41)
		server.unsorted = true
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib")
		Expect(err).ToNot(HaveOccurred())

		Expect(filesIn(fsys, ".")).To(Equal(expected))
	})

	It("lists only the target folders, and ignores similar names", func() {
		server.put("lib/A/1.mp3", []byte("x"))
		server.put("lib/A/B/2.mp3", []byte("x"))
		server.put("lib/AA/3.mp3", []byte("x"))
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib", "A/B", "A")
		Expect(err).ToNot(HaveOccurred())

		Expect(server.takeRequests()).To(Equal([]string{"LIST prefix=lib/A/ delimiter="}))
		Expect(filesIn(fsys, "A")).To(Equal([]string{"A/1.mp3", "A/B/2.mp3"}))

		fsys, err = forWalk(GinkgoT().Context(), "s3://music/lib", "A", "AA")
		Expect(err).ToNot(HaveOccurred())
		Expect(filesIn(fsys, "AA")).To(Equal([]string{"AA/3.mp3"}))
	})

	It("finds files above the target folders", func() {
		server.put("lib/.ndignore", []byte("Skip"))
		server.put("lib/A/1.mp3", []byte("x"))
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib", "A")
		Expect(err).ToNot(HaveOccurred())

		_, err = fs.Stat(fsys, ".ndignore")
		Expect(err).ToNot(HaveOccurred())
		Expect(fs.ReadFile(fsys, ".ndignore")).To(Equal([]byte("Skip")))
	})

	It("reports a deleted target folder as not existing", func() {
		server.put("lib/A/1.mp3", []byte("x"))
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib", "Gone")
		Expect(err).ToNot(HaveOccurred())

		_, err = fs.Stat(fsys, "Gone")
		Expect(err).To(MatchError(fs.ErrNotExist))
	})

	It("skips folder markers and keys that are not valid paths", func() {
		server.put("lib/Empty/", nil)
		server.put("lib//double.mp3", []byte("x"))
		server.put("lib/A/../up.mp3", []byte("x"))
		server.put("lib/A/1.mp3", []byte("x"))
		fsys, err := forWalk(GinkgoT().Context(), "s3://music/lib")
		Expect(err).ToNot(HaveOccurred())

		Expect(filesIn(fsys, ".")).To(Equal([]string{"A/1.mp3"}))
		Expect(fs.ReadDir(fsys, ".")).To(HaveLen(1))
	})

	Describe("incomplete listings", func() {
		It("fails when a shard cannot be listed", func() {
			putLibrary(130, 41)
			server.intercept = func(w http.ResponseWriter, r *http.Request, key string) bool {
				if key != "" || r.URL.Query().Get("start-after") < "lib/Artist 1" {
					return false
				}
				writeS3Error(w, http.StatusForbidden, "AccessDenied")
				return true
			}
			_, err := forWalk(GinkgoT().Context(), "s3://music/lib")
			Expect(err).To(MatchError(fs.ErrPermission))
		})

		It("fails when the scan is cancelled while listing", func() {
			putLibrary(2, 2)
			ctx, cancel := context.WithCancel(GinkgoT().Context())
			DeferCleanup(cancel)
			var lastErr error
			for _, err := range openLibrary("s3://music/lib").(*s3FS).bucket.list(ctx, minio.ListObjectsOptions{Prefix: "lib/", Recursive: true}) {
				cancel()
				lastErr = err
			}
			Expect(lastErr).To(MatchError(context.Canceled))
		})

		It("fails when the library folder is gone", func() {
			server.put("other/1.mp3", []byte("x"))
			_, err := forWalk(GinkgoT().Context(), "s3://music/lib")
			Expect(err).To(MatchError(fs.ErrNotExist))
		})

		It("fails when the bucket is gone", func() {
			_, err := forWalk(GinkgoT().Context(), "s3://wrong-bucket")
			Expect(err).To(MatchError(fs.ErrNotExist))
		})
	})
})
