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

func TestCrashAtEveryRecordBoundary(t *testing.T) {
	first, err := encodeRecord(walRecord{seq: 1, key: []byte("stable"), value: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	next, err := encodeRecord(walRecord{seq: 2, key: []byte("second"), value: []byte("two")})
	if err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut <= len(next); cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, walFileName), append(first, next[:cut]...), 0600); err != nil {
				t.Fatal(err)
			}
			db, err := Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Put([]byte("after"), []byte("recovered")); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for key, want := range map[string]string{"stable": "one", "after": "recovered", "second": "two"} {
				value, found, err := db.Get([]byte(key))
				expected := key != "second" || cut == len(next)
				if err != nil || found != expected || (found && string(value) != want) {
					t.Fatalf("read %s = %q, found %v, error %v", key, value, found, err)
				}
			}
		})
	}
}

func TestWALExclusiveWriter(t *testing.T) {
	dir := t.TempDir()
	first, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if other, err := Open(dir); err == nil {
		other.Close()
		t.Fatal("two writers can assign the same sequence number")
	}
}

func TestRangeSnapshotDoesNotAliasMutableBuffers(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	key, value := []byte("key"), []byte("value")
	if err := db.Put(key, value); err != nil {
		t.Fatal(err)
	}
	it, err := db.RangeScan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	key[0], value[0] = 'X', 'X'
	if err := db.Put([]byte("key"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal("lost snapshot")
	}
	it.Key()[0], it.Value()[0] = 'Y', 'Y'
	if string(it.Key()) != "key" || string(it.Value()) != "value" {
		t.Fatal("snapshot changed")
	}
	v, found, err := db.Get([]byte("key"))
	if err != nil || !found || string(v) != "new" {
		t.Fatalf("new value: %q %v %v", v, found, err)
	}
}

func TestCompleteWALCorruptionFailsWithoutTruncation(t *testing.T) {
	dir := t.TempDir()
	record, err := encodeRecord(walRecord{seq: 1, key: []byte("key"), value: []byte("value")})
	if err != nil {
		t.Fatal(err)
	}
	record[len(record)-1] ^= 1
	path := filepath.Join(dir, walFileName)
	if err := os.WriteFile(path, record, 0600); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(dir); err == nil {
		db.Close()
		t.Fatal("accepted bad checksum")
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(record, got) {
		t.Fatalf("damaged WAL was modified: %v", err)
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
