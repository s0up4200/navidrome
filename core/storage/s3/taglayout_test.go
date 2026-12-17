package s3

import (
	"bytes"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = DescribeTable("metadataEnd", func(head []byte, expected int) {
	Expect(metadataEnd(head)).To(Equal(int64(expected)))
},
	Entry("decodes the syncsafe size of an ID3v2 tag", []byte("ID3\x03\x00\x00\x00\x09\x10\x05rest"), 10+9*128*128+16*128+5),
	Entry("adds up FLAC blocks up to the last one",
		slices.Concat([]byte("fLaC\x00\x00\x00\x02ab"), []byte("\x86\x01\x00\x00"), bytes.Repeat([]byte{0}, 20)), 4+4+2+4+0x10000),
	Entry("ignores the audio after the last FLAC block", []byte("fLaC\x86\x00\x00\x02ab\x01\x00\x00\x09audio"), 4+4+2),
	Entry("stops at a FLAC block that goes past the start of the file",
		[]byte("fLaC\x00\x00\x00\x02ab\x06\x01\x00\x00image"), 4+4+2+4+0x10000),
	Entry("finds the end of an MP4 moov atom at the start of the file",
		[]byte("\x00\x00\x00\x08ftyp\x00\x00\x00\x09freex\x00\x02\x00\x00moov"), 8+9+0x20000),
	Entry("does not guess when an MP4 starts with its audio", []byte("\x00\x00\x00\x08ftyp\x00\x02\x00\x00mdat"), 0),
	Entry("does not guess for a malformed MP4", []byte("\x00\x00\x00\x08ftyp\x00\x00\x00\x00moov"), 0),
	Entry("does not guess for other formats", []byte("OggS\x00\x02"), 0),
)
