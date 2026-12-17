package ffmpeg

import (
	"errors"
	"fmt"
	"slices"

	"github.com/navidrome/navidrome/core/storage"
)

const (
	remoteInputProtocols = "http,tcp"
	remoteInputFormats   = "aac,ac3,aiff,amr,ape,asf,au,caf,dsf,dts,dtshd,eac3,flac,iff,matroska,mov,mp3,mpc,mpc8," +
		"ogg,shn,tak,tta,w64,wav,wv"
)

var errRemoteInputNotIsolated = errors.New("the transcoding command must pass %s as a separate argument to read remote files")

type inputFile struct {
	path    string
	remote  bool
	release func()
}

func openInput(path string) (inputFile, error) {
	if storage.IsLocal(path) {
		return inputFile{path: path, release: func() {}}, fileExists(path)
	}
	url, release, err := storage.FileURL(path)
	if err != nil {
		return inputFile{}, err
	}
	return inputFile{path: url, remote: true, release: release}, nil
}

func (i inputFile) guardArgs(args []string) ([]string, error) {
	if !i.remote {
		return args, nil
	}
	at := slices.Index(args, i.path)
	if at < 1 {
		return nil, fmt.Errorf("%w: %v", errRemoteInputNotIsolated, args)
	}
	if args[at-1] == "-i" {
		at--
	}
	return slices.Insert(slices.Clone(args), at, "-http_proxy", "",
		"-protocol_whitelist", remoteInputProtocols, "-format_whitelist", remoteInputFormats), nil
}
