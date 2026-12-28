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

func TestExclusiveArchiveModes(t *testing.T) {
	for _, args := range [][]string{
		{"-ship", "-tenant=t"}, {"-ship", "-restore=object"}, {"-ship", "-batches=0"},
		{"-ship", "-mib-per-second=-1"}, {"-tenant=t", "-restore=object", "-out=f", "-mib-per-second=1"},
		{"-tenant=t", "-restore=object", "-out=f", "-from=2025-01-01T00:00:00Z"},
		{"-tenant=t", "-restore=object", "-out=f", "-receipt-days=90"},
		{"-tenant=t", "-out=f", "-from=2025-01-01T00:00:00Z", "-to=2024-01-01T00:00:00Z"},
	} {
		if _, err := parseOptions(args); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	for _, args := range [][]string{{"-ship"}, {"-ship", "-mib-per-second=12"}, {"-tenant=t", "-restore=object", "-out=f"}, {"-tenant=t", "-out=f", "-from=2025-01-01T00:00:00Z", "-to=2025-01-02T00:00:00Z"}} {
		if _, err := parseOptions(args); err != nil {
			t.Errorf("%q: %v", args, err)
		}
	}
}
