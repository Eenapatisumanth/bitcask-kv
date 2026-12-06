package store

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
)

func open(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPutGetDelete(t *testing.T) {
	s := open(t, t.TempDir(), DefaultOptions)
	defer s.Close()

	if err := s.Put("name", []byte("ada")); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get("name"); string(v) != "ada" {
		t.Fatalf("got %q", v)
	}
	s.Put("name", []byte("grace"))
	if v, _ := s.Get("name"); string(v) != "grace" {
		t.Fatalf("overwrite failed, got %q", v)
	}
	s.Delete("name")
	if _, err := s.Get("name"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if err := s.Put("", []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatal("empty key should be rejected")
	}
}

func TestPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, DefaultOptions)
	for i := 0; i < 100; i++ {
		s.Put(fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	s.Delete("k5")
	s.Put("k7", []byte("updated"))
	s.Close()

	s = open(t, dir, DefaultOptions)
	defer s.Close()
	if s.Len() != 99 {
		t.Fatalf("want 99 keys, got %d", s.Len())
	}
	if _, err := s.Get("k5"); !errors.Is(err, ErrNotFound) {
		t.Fatal("deleted key came back after restart")
	}
	if v, _ := s.Get("k7"); string(v) != "updated" {
		t.Fatalf("got %q", v)
	}
}

func TestFileRotation(t *testing.T) {
	s := open(t, t.TempDir(), Options{MaxFileSize: 256})
	defer s.Close()
	for i := 0; i < 50; i++ {
		s.Put(fmt.Sprintf("key-%d", i), bytes.Repeat([]byte("x"), 40))
	}
	if st := s.Stats(); st.DataFiles < 5 {
		t.Fatalf("expected rotation into several files, got %d", st.DataFiles)
	}
	if v, _ := s.Get("key-0"); len(v) != 40 {
		t.Fatal("value in an old file is unreadable")
	}
}

func TestCompactionReclaimsSpace(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, Options{MaxFileSize: 1024})
	for round := 0; round < 20; round++ {
		for i := 0; i < 20; i++ {
			s.Put(fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("round-%d", round)))
		}
	}
	s.Delete("k0")
	before := s.Stats()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	after := s.Stats()
	if after.DiskBytes >= before.DiskBytes/5 {
		t.Fatalf("compaction did not shrink data: %d -> %d", before.DiskBytes, after.DiskBytes)
	}
	if v, _ := s.Get("k3"); string(v) != "round-19" {
		t.Fatalf("got %q after compaction", v)
	}
	s.Put("new", []byte("after-compact"))
	s.Close()

	s = open(t, dir, DefaultOptions)
	defer s.Close()
	if s.Len() != 20 { // 19 surviving k* keys + "new"
		t.Fatalf("want 20 keys after reopen, got %d", s.Len())
	}
}

func TestRecoversFromTornWrite(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, DefaultOptions)
	s.Put("a", []byte("1"))
	s.Put("b", []byte("2"))
	s.Close()

	// simulate a crash halfway through writing a record
	f, _ := os.OpenFile(s.path(1), os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write(encodeRecord([]byte("c"), []byte("333333"), false)[:10])
	f.Close()

	s = open(t, dir, DefaultOptions)
	defer s.Close()
	if s.Len() != 2 {
		t.Fatalf("want 2 keys, got %d", s.Len())
	}
	if err := s.Put("c", []byte("3")); err != nil {
		t.Fatal(err)
	}
}

func TestDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, DefaultOptions)
	s.Put("a", []byte("hello"))
	s.Close()
	data, _ := os.ReadFile(s.path(1))
	data[len(data)-1] ^= 0xFF // flip bits in the value
	os.WriteFile(s.path(1), data, 0o644)

	s = open(t, dir, DefaultOptions)
	defer s.Close()
	if _, err := s.Get("a"); err == nil {
		t.Fatal("corrupted record should not be readable")
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := open(t, t.TempDir(), DefaultOptions)
	defer s.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("g%d-%d", g, i)
				s.Put(key, []byte(key))
				if v, err := s.Get(key); err != nil || string(v) != key {
					t.Errorf("read-your-write failed for %s", key)
				}
			}
		}(g)
	}
	wg.Wait()
	if s.Len() != 1600 {
		t.Fatalf("want 1600 keys, got %d", s.Len())
	}
}

func BenchmarkPut(b *testing.B) {
	s, _ := Open(b.TempDir(), DefaultOptions)
	defer s.Close()
	val := bytes.Repeat([]byte("v"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Put(fmt.Sprintf("key-%d", i), val)
	}
}

func BenchmarkGet(b *testing.B) {
	s, _ := Open(b.TempDir(), DefaultOptions)
	defer s.Close()
	val := bytes.Repeat([]byte("v"), 100)
	for i := 0; i < 10000; i++ {
		s.Put(fmt.Sprintf("key-%d", i), val)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get(fmt.Sprintf("key-%d", i%10000))
	}
}
