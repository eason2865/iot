package archive

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"time"
)

type Sink interface {
	Archive(ctx context.Context, key string, f *os.File, hash string, size int64) error
}

type Object struct {
	Key, Sum string
	Size     int64
}

// Upload writes the canonical JSONL page and returns its immutable identity
// only after the sink has verified the transferred bytes.
func Upload(ctx context.Context, sink Sink, tenant string, first time.Time, lines [][]byte) (Object, error) {
	var object Object
	f, err := os.CreateTemp("", "iot-archive-*")
	if err != nil {
		return Object{}, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	digest := sha256.New()
	// Bound compression time on large, poorly compressible records. The
	// immutable key still covers the exact bytes verified by the sink.
	buffer := bufio.NewWriterSize(io.MultiWriter(f, digest), 128<<10)
	out, err := gzip.NewWriterLevel(buffer, gzip.BestSpeed)
	if err != nil {
		return Object{}, err
	}
	for _, line := range lines {
		if err := ctx.Err(); err != nil {
			return Object{}, err
		}
		if _, err = out.Write(line); err != nil {
			return Object{}, err
		}
		if _, err = out.Write([]byte{'\n'}); err != nil {
			return Object{}, err
		}
	}

	if err = out.Close(); err != nil {
		return Object{}, err
	}
	if err = buffer.Flush(); err != nil {
		return Object{}, err
	}
	if object.Size, err = f.Seek(0, io.SeekCurrent); err != nil {
		return Object{}, err
	}
	object.Sum = fmt.Sprintf("%x", digest.Sum(nil))
	object.Key = fmt.Sprintf("%s/%s/%s.jsonl.gz", tenant, first.UTC().Format("2006/01/02"), object.Sum)
	if err = sink.Archive(ctx, object.Key, f, object.Sum, object.Size); err != nil {
		return Object{}, err
	}
	return object, nil
}
