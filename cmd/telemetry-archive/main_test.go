package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestArchivePublication(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "day.jsonl.gz")
	if _, err := writeArchive(dest, func(w io.Writer) error { _, _ = io.WriteString(w, "partial"); return io.ErrUnexpectedEOF }); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	write := func(w io.Writer) error { _, err := io.WriteString(w, "{}\n"); return err }
	sum, err := writeArchive(dest, write)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeArchive(dest, write); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	data, err := os.ReadFile(dest)
	if err != nil || sum != fmt.Sprintf("%x", sha256.Sum256(data)) {
		t.Fatal(sum, err)
	}
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if out, err := io.ReadAll(r); err != nil || string(out) != "{}\n" {
		t.Fatal(string(out), err)
	}
}
