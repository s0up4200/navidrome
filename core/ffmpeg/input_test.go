package ffmpeg

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("guardArgs", func() {
	const remoteURL = "http://127.0.0.1:1234/token/song.flac"
	guard := []string{"-http_proxy", "", "-protocol_whitelist", remoteInputProtocols, "-format_whitelist", remoteInputFormats}
	remote := inputFile{path: remoteURL, remote: true}

	It("guards the input of every command that reads a remote file", func() {
		transcode, err := remote.guardArgs([]string{"ffmpeg", "-ss", "10", "-i", remoteURL, "-f", "mp3", "-"})
		Expect(err).ToNot(HaveOccurred())
		Expect(transcode).To(Equal(append(append([]string{"ffmpeg", "-ss", "10"}, guard...), "-i", remoteURL, "-f", "mp3", "-")))

		probe, err := remote.guardArgs([]string{"ffprobe", "-show_streams", remoteURL})
		Expect(err).ToNot(HaveOccurred())
		Expect(probe).To(Equal(append(append([]string{"ffprobe", "-show_streams"}, guard...), remoteURL)))
	})

	It("refuses a custom command where the input cannot be guarded", func() {
		_, err := remote.guardArgs([]string{"sh", "-c", "ffmpeg -i " + remoteURL})
		Expect(err).To(MatchError(errRemoteInputNotIsolated))
	})

	It("does not allow playlist formats, which can point to other hosts", func() {
		for _, format := range []string{"hls", "concat", "dash", "applehttp", "sdp", "rtsp"} {
			Expect(remoteInputFormats).ToNot(MatchRegexp(`(^|,)` + format + `(,|$)`))
		}
	})

	It("leaves the command of a local file unchanged", func() {
		args := []string{"ffmpeg", "-i", "/music/a.flac", "-"}
		Expect(inputFile{path: "/music/a.flac"}.guardArgs(args)).To(Equal(args))
	})
})
