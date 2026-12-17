package storage

import (
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"testing/fstest"

	"github.com/navidrome/navidrome/model/metadata"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

type bucketFS struct{ fs.FS }

func (bucketFS) ReadTags(...string) (map[string]metadata.Info, error) { return nil, nil }

type bucketStorage struct {
	files fstest.MapFS
	u     url.URL
}

func (b bucketStorage) FS() (MusicFS, error) {
	root := filepath.ToSlash(filepath.Join(b.u.Host, b.u.Path))
	sub, err := fs.Sub(b.files, root)
	return bucketFS{sub}, err
}

var _ = Describe("library paths", func() {
	BeforeEach(func() {
		registry = map[string]constructor{}
		files := fstest.MapFS{
			"bucket/My Music/100% #1?/song.mp3": {Data: []byte("remote")},
			"bucket/root.mp3":                   {Data: []byte("root")},
		}
		Register(S3SchemaID, func(u url.URL) Storage { return bucketStorage{files: files, u: u} })
	})

	read := func(path string) string {
		GinkgoHelper()
		f, err := Open(path)
		Expect(err).ToNot(HaveOccurred())
		defer f.Close()
		data, err := io.ReadAll(f)
		Expect(err).ToNot(HaveOccurred())
		return string(data)
	}

	It("opens a remote file by the path that filepath.Join builds from its library", func() {
		Expect(read(filepath.Join("s3://bucket/My Music", "100% #1?/song.mp3"))).To(Equal("remote"))
		Expect(read(filepath.Join("s3://bucket", "root.mp3"))).To(Equal("root"))
	})

	It("opens a local file", func() {
		path := filepath.Join(GinkgoT().TempDir(), "song.mp3")
		Expect(os.WriteFile(path, []byte("local"), 0600)).To(Succeed())
		Expect(read(path)).To(Equal("local"))
	})

	It("reports a missing remote file as not existing", func() {
		_, err := Open("s3://bucket/gone.mp3")
		Expect(err).To(MatchError(fs.ErrNotExist))
		_, err = Stat("s3://bucket/gone.mp3")
		Expect(err).To(MatchError(fs.ErrNotExist))
	})

	It("lists a remote folder", func() {
		entries, err := ReadDir(filepath.Join("s3://bucket", "My Music", "100% #1?"))
		Expect(err).ToNot(HaveOccurred())
		Expect(entries).To(HaveLen(1))
		Expect(entries[0].Name()).To(Equal("song.mp3"))
	})

	DescribeTable("CleanLibraryPath", func(path, expected string) {
		Expect(CleanLibraryPath(path)).To(Equal(expected))
	},
		Entry("keeps the scheme", "s3://bucket/music", "s3://bucket/music"),
		Entry("restores a collapsed scheme", "s3:/bucket/music", "s3://bucket/music"),
		Entry("restores a scheme collapsed on Windows", "./s3:/bucket/music", "s3://bucket/music"),
		Entry("removes extra slashes", "s3://bucket//music/", "s3://bucket/music"),
		Entry("cleans a bare bucket", "s3://bucket/", "s3://bucket"),
		Entry("cleans a local path", "/music//library/", filepath.Clean("/music/library")),
	)
})
