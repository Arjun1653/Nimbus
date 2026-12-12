package consensus

import (
	"bytes"
	"testing"

	"github.com/apadewar/nimbus/storage"
)

func TestMachineRecoversAppliedState(t *testing.T) {
	dir := t.TempDir()
	kv, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	m, err := OpenMachine(kv)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte{0xff, 0x00, 0xfe}
	data, err := EncodeCommand(Command{Key: key, Value: []byte("value")})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, Entry{Term: 1, Data: data}); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(3, Entry{Data: data}); err == nil {
		t.Fatal("accepted skipped index")
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	m, err = OpenMachine(kv)
	if err != nil {
		t.Fatal(err)
	}
	value, found := m.Get(key)
	if !found || !bytes.Equal(value, []byte("value")) || m.Applied() != 1 {
		t.Fatal("state not recovered")
	}
	records, err := m.scan([]byte{0xff}, nil)
	if err != nil || len(records) != 1 || !bytes.Equal(records[0].Key, key) {
		t.Fatalf("scan recovered binary key: %v, %v", records, err)
	}
	records, err = m.scan(nil, key)
	if err != nil || len(records) != 0 {
		t.Fatalf("range scan included exclusive end: %v, %v", records, err)
	}
	if err := m.Apply(1, Entry{Data: data}); err == nil {
		t.Fatal("accepted already applied index")
	}
	data, err = EncodeCommand(Command{Key: key, Delete: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(2, Entry{Data: data}); err != nil {
		t.Fatal(err)
	}
	if _, found := m.Get(key); found {
		t.Fatal("delete not applied")
	}
}

func TestMachineRejectsInvalidCommandWithoutAdvancing(t *testing.T) {
	kv, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	m, err := OpenMachine(kv)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, Entry{Data: []byte("not json")}); err == nil {
		t.Fatal("accepted invalid command")
	}
	if m.Applied() != 0 {
		t.Fatal("invalid command advanced applied index")
	}
}
