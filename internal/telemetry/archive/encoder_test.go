package archive

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand"
	"os"
	"testing"
	"time"
)

type captureSink struct{ compressed []byte }

func (s *captureSink) Archive(_ context.Context, _ string, f *os.File, _ string, size int64) error {
	var err error
	s.compressed, err = io.ReadAll(io.NewSectionReader(f, 0, size))
	return err
}

func TestUploadFlushesBeforeHashAndSize(t *testing.T) {
	data := make([]byte, 256<<10)
	_, _ = rand.New(rand.NewSource(1)).Read(data)
	for _, line := range [][]byte{[]byte("{}"), []byte(fmt.Sprintf(`{"data":"%s"}`, base64.StdEncoding.EncodeToString(data)))} {
		sink := new(captureSink)
		obj, err := Upload(t.Context(), sink, "t", time.Unix(0, 0), [][]byte{line})
		if err != nil {
			t.Fatal(err)
		}
		if obj.Size != int64(len(sink.compressed)) || obj.Sum != fmt.Sprintf("%x", sha256.Sum256(sink.compressed)) {
			t.Fatal("wrong compressed size or digest")
		}
		reader, err := gzip.NewReader(bytes.NewReader(sink.compressed))
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(got, append(line, '\n')) {
			t.Fatalf("incomplete archive: length=%d err=%v", len(got), err)
		}
	}
}
