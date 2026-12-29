package archive

import (
	"bufio"
	"bytes"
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
	buffer := bufio.NewWriterSize(io.MultiWriter(f, digest), 128<<10)
	out, err := gzip.NewWriterLevel(buffer, compressionLevel(lines))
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

// BestSpeed can store nearly verbatim blocks for independent Base64 readings.
// Sample across the page before choosing Huffman coding. Repetitive telemetry
// still benefits from the normal dictionary, including long repeated values.
func compressionLevel(lines [][]byte) int {
	const sampleSize = 64 << 10
	// Skip the probe on small pages. Spread the sample over up to eight
	// records so a single atypical device does not decide the whole page.
	n := min(len(lines), 8)
	if n == 0 || len(lines[0]) < sampleSize/n {
		return gzip.BestSpeed
	}
	sample := make([]byte, 0, sampleSize)
	for i := range n {
		line := lines[i*len(lines)/n]
		if len(line) < sampleSize/n {
			return gzip.BestSpeed
		}
		sample = append(sample, line[:sampleSize/n]...)
	}
	var compressed bytes.Buffer
	probe, _ := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	_, _ = probe.Write(sample)
	_ = probe.Close()
	// Even when the sample achieves the usual Base64 ratio (~75%),
	// subsequent blocks may be stored verbatim by BestSpeed.
	if compressed.Len() >= len(sample)*7/10 {
		return gzip.HuffmanOnly
	}
	return gzip.BestSpeed
}
