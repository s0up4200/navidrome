package s3

import (
	"bytes"
	"encoding/binary"
)

func metadataEnd(head []byte) int64 {
	switch {
	case bytes.HasPrefix(head, []byte("ID3")) && len(head) >= 10:
		return id3v2End(head)
	case bytes.HasPrefix(head, []byte("fLaC")):
		return flacMetadataEnd(head)
	case len(head) >= 8 && string(head[4:8]) == "ftyp":
		return mp4MetadataEnd(head)
	default:
		return 0
	}
}

func id3v2End(head []byte) int64 {
	size := int64(0)
	for _, b := range head[6:10] {
		size = size<<7 | int64(b&0x7f)
	}
	return 10 + size
}

func flacMetadataEnd(head []byte) int64 {
	const lastBlockFlag = 0x80
	end := int64(4)
	for end+4 <= int64(len(head)) {
		header := binary.BigEndian.Uint32(head[end:])
		end += 4 + int64(header&0xffffff)
		if byte(header>>24)&lastBlockFlag != 0 {
			break
		}
	}
	return end
}

func mp4MetadataEnd(head []byte) int64 {
	offset := int64(0)
	for offset+8 <= int64(len(head)) {
		size := int64(binary.BigEndian.Uint32(head[offset:]))
		if size < 8 {
			return 0
		}
		atom := string(head[offset+4 : offset+8])
		offset += size
		if atom == "moov" {
			return offset
		}
	}
	return 0
}
