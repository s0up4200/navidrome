package s3

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/navidrome/navidrome/conf"
	"github.com/navidrome/navidrome/core/storage"
	"github.com/navidrome/navidrome/core/storage/local"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func openLibrary(path string) storage.MusicFS {
	GinkgoHelper()
	store, err := storage.For(path)
	Expect(err).ToNot(HaveOccurred())
	fsys, err := store.FS()
	Expect(err).ToNot(HaveOccurred())
	return fsys
}

func randomBytes(size int) []byte {
	data := make([]byte, size)
	source := rand.NewChaCha8([32]byte{1})
	_, _ = source.Read(data)
	return data
}

var _ = Describe("s3FS", func() {
	var server *fakeS3

	BeforeEach(func() {
		var opts conf.S3Options
		server, opts = newFakeS3()
		conf.Update(func(c *conf.Options) { c.S3 = opts })
		previousWait, previousStall := firstResumeWait, stallTimeout
		firstResumeWait = time.Millisecond
		DeferCleanup(func() { firstResumeWait, stallTimeout = previousWait, previousStall })
	})

	Describe("reading a file", func() {
		It("returns every byte of a file larger than all the read windows", func() {
			data := randomBytes(13 << 20)
			server.put("lib/a.flac", data)

			got, err := fs.ReadFile(openLibrary("s3://music/lib"), "a.flac")

			Expect(err).ToNot(HaveOccurred())
			Expect(bytes.Equal(got, data)).To(BeTrue())
			Expect(server.takeRequests()).To(Equal([]string{
				"GET lib/a.flac bytes=0-65535",
				"GET lib/a.flac bytes=65536-589823",
				"GET lib/a.flac bytes=589824-2686975",
				"GET lib/a.flac bytes=2686976-11075583",
				"GET lib/a.flac bytes=11075584-",
			}))
		})

		It("reads only from the requested position after a seek", func() {
			data := randomBytes(8 << 20)
			server.put("a.flac", data)
			f, err := openLibrary("s3://music").Open("a.flac")
			Expect(err).ToNot(HaveOccurred())
			defer f.Close()

			_, err = f.(io.Seeker).Seek(5<<20, io.SeekStart)
			Expect(err).ToNot(HaveOccurred())
			got := make([]byte, 1000)
			_, err = io.ReadFull(f, got)

			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(Equal(data[5<<20 : 5<<20+1000]))
			Expect(server.takeRequests()).To(Equal([]string{"GET a.flac bytes=0-65535", "GET a.flac bytes=5242880-5767167"}))
		})

		It("resumes where it stopped when the server drops the connection", func() {
			data := randomBytes(400 << 10)
			server.put("a.flac", data)
			drops := 2
			server.intercept = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				var start int
				if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &start); err != nil || start == 0 || drops == 0 {
					return false
				}
				drops--
				w.Header().Set("ETag", fakeObject{data: data}.etag())
				w.Header().Set("Last-Modified", fakeModTime.Format(http.TimeFormat))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(data)-start))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[start : start+50_000])
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			}

			got, err := fs.ReadFile(openLibrary("s3://music"), "a.flac")

			Expect(err).ToNot(HaveOccurred())
			Expect(bytes.Equal(got, data)).To(BeTrue())
			Expect(server.takeRequests()).To(Equal([]string{
				"GET a.flac bytes=0-65535", "GET a.flac bytes=65536-", "GET a.flac bytes=115536-", "GET a.flac bytes=165536-",
			}))
		})

		It("resumes when the server stops sending without closing the connection", func() {
			stallTimeout = 50 * time.Millisecond
			data := randomBytes(400 << 10)
			server.put("a.flac", data)
			stalled := false
			server.intercept = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				if stalled || r.Header.Get("Range") != "bytes=65536-" {
					return false
				}
				stalled = true
				w.Header().Set("ETag", fakeObject{data: data}.etag())
				w.Header().Set("Last-Modified", fakeModTime.Format(http.TimeFormat))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 65536-%d/%d", len(data)-1, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(data)-65536))
				w.WriteHeader(http.StatusPartialContent)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return true
			}

			got, err := fs.ReadFile(openLibrary("s3://music"), "a.flac")

			Expect(err).ToNot(HaveOccurred())
			Expect(stalled).To(BeTrue())
			Expect(bytes.Equal(got, data)).To(BeTrue())
		})

		It("fails instead of mixing two versions of a file that is replaced while being read", func() {
			server.put("a.flac", randomBytes(400<<10))
			f, err := openLibrary("s3://music").Open("a.flac")
			Expect(err).ToNot(HaveOccurred())
			defer f.Close()
			server.put("a.flac", bytes.Repeat([]byte{1}, 400<<10))

			_, err = io.ReadAll(f)

			Expect(err).To(MatchError(errObjectChanged))
		})

		It("opens an empty file", func() {
			server.put("empty.txt", nil)
			got, err := fs.ReadFile(openLibrary("s3://music"), "empty.txt")
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(BeEmpty())
		})

		It("finds names with characters that are special in URLs", func() {
			name := "Who? #1/100% + más & 日本.mp3"
			server.put("My Lib/"+name, []byte("audio"))
			got, err := fs.ReadFile(openLibrary("s3://music/My Lib"), name)
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(Equal([]byte("audio")))
		})
	})

	Describe("errors", func() {
		It("reports a missing file, folder or bucket as not existing", func() {
			server.put("lib/a.mp3", []byte("x"))
			_, err := openLibrary("s3://music/lib").Open("b.mp3")
			Expect(err).To(MatchError(fs.ErrNotExist))
			_, err = fs.Stat(openLibrary("s3://music/other"), ".")
			Expect(err).To(MatchError(fs.ErrNotExist))
			_, err = fs.Stat(openLibrary("s3://wrong-bucket"), ".")
			Expect(err).To(MatchError(fs.ErrNotExist))
		})

		It("reports a refused request as a permission error", func() {
			server.put("a.mp3", []byte("x"))
			server.intercept = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
				writeS3Error(w, http.StatusForbidden, "AccessDenied")
				return true
			}
			_, err := openLibrary("s3://music").Open("a.mp3")
			Expect(err).To(MatchError(fs.ErrPermission))
			_, err = fs.Stat(openLibrary("s3://music"), ".")
			Expect(err).To(MatchError(fs.ErrPermission))
		})

		It("refuses a path without a bucket", func() {
			store, err := storage.For("s3://")
			Expect(err).ToNot(HaveOccurred())
			_, err = store.FS()
			Expect(err).To(MatchError(fs.ErrInvalid))
		})
	})

	It("lists the files and folders directly inside a folder", func() {
		server.put("lib/Artist/Album/01.mp3", []byte("x"))
		server.put("lib/Artist/artist.jpg", []byte("xy"))
		server.put("lib/Artist/", nil)
		server.put("lib/Other/02.mp3", []byte("x"))

		entries, err := fs.ReadDir(openLibrary("s3://music/lib"), "Artist")

		Expect(err).ToNot(HaveOccurred())
		Expect(entries).To(HaveLen(2))
		Expect(entries[0].Name()).To(Equal("Album"))
		Expect(entries[0].IsDir()).To(BeTrue())
		Expect(entries[1].Name()).To(Equal("artist.jpg"))
		Expect(entries[1].IsDir()).To(BeFalse())
	})

	It("reports the same modification time from a listing, Stat and an open file", func() {
		server.put("a.mp3", []byte("x"))
		fsys := openLibrary("s3://music")
		entries, err := fs.ReadDir(fsys, ".")
		Expect(err).ToNot(HaveOccurred())
		listed, _ := entries[0].Info()
		stat, err := fs.Stat(fsys, "a.mp3")
		Expect(err).ToNot(HaveOccurred())
		f, err := fsys.Open("a.mp3")
		Expect(err).ToNot(HaveOccurred())
		defer f.Close()
		opened, _ := f.Stat()

		Expect(listed.ModTime()).To(BeTemporally("==", stat.ModTime()))
		Expect(listed.ModTime()).To(BeTemporally("==", opened.ModTime()))
	})

	Describe("ReadTags", func() {
		fixture := func(name string) []byte {
			GinkgoHelper()
			data, err := os.ReadFile(filepath.Join("tests", "fixtures", name))
			Expect(err).ToNot(HaveOccurred())
			return data
		}

		DescribeTable("reads the same metadata as from a local file", func(name string) {
			server.put(name, fixture(name))
			expected, err := local.NewExtractor(os.DirFS("tests/fixtures"), "").Parse(name)
			Expect(err).ToNot(HaveOccurred())
			Expect(expected).To(HaveKey(name))

			got, err := openLibrary("s3://music").ReadTags(name)

			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(HaveKey(name))
			Expect(got[name].Tags).To(Equal(expected[name].Tags))
			Expect(got[name].AudioProperties).To(Equal(expected[name].AudioProperties))
			Expect(got[name].HasPicture).To(Equal(expected[name].HasPicture))
			Expect(got[name].FileInfo.Size()).To(Equal(int64(len(fixture(name)))))
			Expect(got[name].FileInfo.BirthTime()).To(BeTemporally("==", fakeModTime.Truncate(time.Second)))
		},
			Entry("mp3", "01 Invisible (RED) Edit Version.mp3"),
			Entry("flac", "test.flac"),
			Entry("m4a", "01 Invisible (RED) Edit Version.m4a"),
			Entry("ogg", "test.ogg"),
			Entry("opus", "test.opus"),
			Entry("wma", "test.wma"),
			Entry("wav", "test.wav"),
			Entry("aiff", "test.aiff"),
			Entry("wavpack", "test.wv"),
		)

		It("fetches only the start and the end of a large file during a scan", func() {
			data := append(fixture("test.flac"), make([]byte, 20<<20)...)
			server.put("big.flac", data)
			walk, err := openLibrary("s3://music").(storage.WalkFS).ForWalk(GinkgoT().Context())
			Expect(err).ToNot(HaveOccurred())
			server.takeRequests()

			got, err := walk.ReadTags("big.flac")

			Expect(err).ToNot(HaveOccurred())
			Expect(got["big.flac"].Tags).To(HaveKeyWithValue("title", []string{"Title"}))
			Expect(server.takeRequests()).To(ConsistOf(
				"GET big.flac bytes=0-65535",
				fmt.Sprintf("GET big.flac bytes=%d-%d", len(data)-tailSize, len(data)-1),
			))
		})

		It("fetches a large embedded picture with a single extra request", func() {
			const pictureSize = 3 << 20
			tag := []byte("ID3\x03\x00\x00")
			frame := append([]byte("APIC"), byte(pictureSize>>24), byte(pictureSize>>16), byte(pictureSize>>8&0xff), byte(pictureSize&0xff), 0, 0)
			body := make([]byte, pictureSize)
			copy(body, "\x00image/jpeg\x00\x03\x00\xff\xd8\xff")
			size := len(frame) + len(body)
			tag = append(tag, byte(size>>21&0x7f), byte(size>>14&0x7f), byte(size>>7&0x7f), byte(size&0x7f))
			data := slices.Concat(tag, frame, body, fixture("no_replaygain.mp3"), make([]byte, 64<<10))
			server.put("art.mp3", data)

			got, err := openLibrary("s3://music").ReadTags("art.mp3")

			Expect(err).ToNot(HaveOccurred())
			Expect(got["art.mp3"].HasPicture).To(BeTrue())
			Expect(server.takeRequests()).To(ContainElement(HavePrefix("GET art.mp3 bytes=65536-" + strconv.Itoa(10+size+metadataSlack-1))))
		})

		It("reads ahead when the search for the last MP3 frame goes backwards", func() {
			server.put("junk.mp3", append(fixture("test.mp3"), make([]byte, 20<<20)...))

			got, err := openLibrary("s3://music").ReadTags("junk.mp3")

			Expect(err).ToNot(HaveOccurred())
			Expect(got["junk.mp3"].Tags).To(HaveKeyWithValue("title", []string{"Song"}))
			Expect(len(server.takeRequests())).To(BeNumerically("<", 30))
		})

		It("returns the readable files and an error naming the one that could not be fetched", func() {
			server.put("good.mp3", fixture("test.mp3"))
			server.put("bad.mp3", fixture("test.mp3"))
			server.intercept = func(w http.ResponseWriter, _ *http.Request, key string) bool {
				if key != "bad.mp3" {
					return false
				}
				writeS3Error(w, http.StatusForbidden, "AccessDenied")
				return true
			}

			got, err := openLibrary("s3://music").ReadTags("good.mp3", "bad.mp3")

			Expect(err).To(MatchError(ContainSubstring("bad.mp3")))
			Expect(errors.Is(err, fs.ErrPermission)).To(BeTrue())
			Expect(got).To(HaveLen(1))
			Expect(got).To(HaveKey("good.mp3"))
		})

		It("reports a file that becomes unreadable halfway, instead of returning it without tags", func() {
			data := append(fixture("test.ogg"), make([]byte, 1<<20)...)
			server.put("a.ogg", data)
			server.intercept = func(w http.ResponseWriter, r *http.Request, _ string) bool {
				if r.Header.Get("Range") == "bytes=0-65535" {
					return false
				}
				writeS3Error(w, http.StatusForbidden, "AccessDenied")
				return true
			}

			got, err := openLibrary("s3://music").ReadTags("a.ogg")

			Expect(err).To(MatchError(fs.ErrPermission))
			Expect(got).To(BeEmpty())
		})
	})

	Describe("OpenForTags", func() {
		It("returns every byte, whatever the order of the reads", func() {
			data := randomBytes(7 << 20)
			server.put("a.flac", data)
			f, err := openLibrary("s3://music").(storage.TagFS).OpenForTags("a.flac")
			Expect(err).ToNot(HaveOccurred())
			defer f.Close()

			offsets := []int{len(data) - 10, 0, 3 << 20, 65530, len(data) - tailSize - 5, 100, 6 << 20, 3<<20 - 7, 0}
			for _, offset := range offsets {
				_, err := f.(io.Seeker).Seek(int64(offset), io.SeekStart)
				Expect(err).ToNot(HaveOccurred())
				got := make([]byte, min(700_000, len(data)-offset))
				_, err = io.ReadFull(f, got)
				Expect(err).ToNot(HaveOccurred())
				Expect(bytes.Equal(got, data[offset:offset+len(got)])).To(BeTrue(), "at offset %d", offset)
			}
		})
	})

	Describe("FileURL", func() {
		It("serves ranges of the file until it is released", func() {
			data := randomBytes(300 << 10)
			server.put("lib/Who? #1.flac", data)
			fileURL, release, err := openLibrary("s3://music/lib").(storage.URLFS).FileURL("Who? #1.flac")
			Expect(err).ToNot(HaveOccurred())
			Expect(fileURL).To(HavePrefix("http://127.0.0.1:"))

			get := func() (int, []byte) {
				req, err := http.NewRequestWithContext(GinkgoT().Context(), http.MethodGet, fileURL, nil)
				Expect(err).ToNot(HaveOccurred())
				req.Header.Set("Range", "bytes=100000-199999")
				resp, err := http.DefaultClient.Do(req)
				Expect(err).ToNot(HaveOccurred())
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				Expect(err).ToNot(HaveOccurred())
				return resp.StatusCode, body
			}
			status, body := get()
			Expect(status).To(Equal(http.StatusPartialContent))
			Expect(bytes.Equal(body, data[100000:200000])).To(BeTrue())

			release()
			status, _ = get()
			Expect(status).To(Equal(http.StatusNotFound))
		})

		It("reports a missing file before any program is started", func() {
			_, _, err := openLibrary("s3://music").(storage.URLFS).FileURL("gone.flac")
			Expect(err).To(MatchError(fs.ErrNotExist))
		})
	})

	It("shares one client between calls until the configuration changes", func() {
		opts := conf.Server().S3
		first, err := getClient(opts)
		Expect(err).ToNot(HaveOccurred())
		second, err := getClient(opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(second).To(BeIdenticalTo(first))

		opts.SecretKey = "rotated"
		third, err := getClient(opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(third).ToNot(BeIdenticalTo(first))
	})
})
