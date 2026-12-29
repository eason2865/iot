package archive

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"testing"
	"time"
)

type captureSink struct{ compressed []byte }

func (s *captureSink) Archive(_ context.Context, _ string, f io.ReadSeeker, _ string, size int64) error {
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil || end != size {
		return fmt.Errorf("seek to compressed size %d: got %d, err=%v", size, end, err)
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.compressed, err = io.ReadAll(f)
	return err
}

func TestUploadFinalizesBeforeHashAndSize(t *testing.T) {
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

// Distinct, incompressible sensor blobs still have Base64 redundancy. Avoid
// uploading and reading back almost the full text on every archive page.
func TestUploadCompressesIndependentBase64Records(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	data := make([]byte, 6144)
	var lines [][]byte
	var raw int64
	for i := range 128 {
		_, _ = random.Read(data)
		line := []byte(fmt.Sprintf(`{"msgId":"%d","payload":{"data":"%s"}}`, i, base64.StdEncoding.EncodeToString(data)))
		lines = append(lines, line)
		raw += int64(len(line) + 1)
	}
	sink := new(captureSink)
	obj, err := Upload(t.Context(), sink, "t", time.Unix(0, 0), lines)
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size > raw*85/100 {
		t.Fatalf("compressed=%d raw=%d", obj.Size, raw)
	}
	reader, err := gzip.NewReader(bytes.NewReader(sink.compressed))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, append(bytes.Join(lines, []byte{'\n'}), '\n')) {
		t.Fatal("archive did not preserve the original JSON lines", err)
	}
}

func TestRepeatedReadingsKeepDictionaryCompression(t *testing.T) {
	line := bytes.Repeat([]byte("0123456789"), 819)
	lines := make([][]byte, 32)
	for i := range lines {
		lines[i] = line
	}
	if compressionLevel(lines) != gzip.BestSpeed {
		t.Fatal("repeated values should retain dictionary compression")
	}
}

func TestUploadDoesNotStageOnDisk(t *testing.T) {
	// A read-only CronJob has no writable scratch directory.
	t.Setenv("TMPDIR", t.TempDir()+"/missing")
	sink := new(captureSink)
	if _, err := Upload(t.Context(), sink, "t", time.Unix(0, 0), [][]byte{[]byte("{}")}); err != nil {
		t.Fatal(err)
	}
}

func TestUploadRejectsOversizedPageBeforeStaging(t *testing.T) {
	line := make([]byte, 1<<20)
	var lines [][]byte
	for range 32 {
		lines = append(lines, line)
	}
	sink := new(captureSink)
	_, err := Upload(t.Context(), sink, "t", time.Unix(0, 0), lines)
	if !errors.Is(err, ErrTenantData) || sink.compressed != nil {
		t.Fatalf("oversized JSONL page: uploaded=%v err=%v", sink.compressed != nil, err)
	}
}
