package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestStorePersistsAndRecovers(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put([]byte("alpha"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := store.Put([]byte("beta"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete([]byte("beta")); err != nil {
		t.Fatal(err)
	}
	if got := store.Seq(); got != 3 {
		t.Fatalf("Seq() = %d, want 3", got)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	value, found, err := store.Get([]byte("alpha"))
	if err != nil || !found || !bytes.Equal(value, []byte("one")) {
		t.Fatalf("alpha = %q, found=%v, err=%v", value, found, err)
	}
	if _, found, err := store.Get([]byte("beta")); err != nil || found {
		t.Fatalf("deleted beta found=%v err=%v", found, err)
	}
	if got := store.Seq(); got != 3 {
		t.Fatalf("recovered Seq() = %d, want 3", got)
	}
}

func TestRangeScanIsOrderedAndExcludesTombstones(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, key := range []string{"delta", "alpha", "charlie", "bravo", "echo"} {
		if err := store.Put([]byte(key), []byte(key+"-value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Delete([]byte("charlie")); err != nil {
		t.Fatal(err)
	}
	it, err := store.RangeScan([]byte("bravo"), []byte("echo"))
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var got []string
	for it.Next() {
		got = append(got, string(it.Key()))
	}
	want := []string{"bravo", "delta"}
	if len(got) != len(want) {
		t.Fatalf("range = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("range = %v, want %v", got, want)
		}
	}
}

func TestRecoveryDiscardsIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put([]byte("durable"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, walFileName)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0, 1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	value, found, err := store.Get([]byte("durable"))
	if err != nil || !found || !bytes.Equal(value, []byte("value")) {
		t.Fatalf("durable = %q, found=%v, err=%v", value, found, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(walHeaderLen+len("durable")+len("value")) {
		t.Fatalf("WAL size after tail recovery = %d", info.Size())
	}
}

func TestBTreeSplitAndRecovery(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i := 0; i < 200; i++ {
		key := []byte(string(rune(i + 1)))
		if err := store.Put(key, key); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i := 0; i < 200; i++ {
		key := []byte(string(rune(i + 1)))
		value, found, err := store.Get(key)
		if err != nil || !found || !bytes.Equal(value, key) {
			t.Fatalf("key %d: value=%v found=%v err=%v", i, value, found, err)
		}
	}
}

func BenchmarkStorePut(b *testing.B) {
	store, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	value := []byte("benchmark-value")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.Put([]byte(fmt.Sprintf("key-%08d", i)), value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreGet(b *testing.B) {
	store, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	const datasetSize = 1000
	keys := make([][]byte, datasetSize)
	for i := 0; i < datasetSize; i++ {
		keys[i] = []byte(fmt.Sprintf("key-%08d", i))
		if err := store.Put(keys[i], []byte("benchmark-value")); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := keys[i%datasetSize]
		if _, found, err := store.Get(key); err != nil || !found {
			b.Fatalf("Get(%q): found=%v err=%v", key, found, err)
		}
	}
}
