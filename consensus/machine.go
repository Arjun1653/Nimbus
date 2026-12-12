package consensus

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/apadewar/nimbus/storage"
)

// Command is a state-machine mutation encoded into a Raft log entry.
// Delete removes Key; otherwise Value is stored under Key.
type Command struct {
	Key    []byte `json:"key"`
	Value  []byte `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

// EncodeCommand validates and serializes a mutation for Node.Propose.
func EncodeCommand(command Command) ([]byte, error) {
	if len(command.Key) == 0 {
		return nil, errors.New("consensus: empty command key")
	}
	if command.Delete && len(command.Value) != 0 {
		return nil, errors.New("consensus: delete command has a value")
	}
	return json.Marshal(command)
}

type machineSnapshot struct {
	Applied uint64            `json:"applied"`
	Values  map[string][]byte `json:"values"`
}

// Machine is a durable key-value state machine. Use a dedicated KV instance;
// its snapshot and applied index are stored atomically in one KV mutation.
type Machine struct {
	mu       sync.Mutex
	kv       storage.KV
	snapshot machineSnapshot
}

var machineKey = []byte("nimbus/raft/machine")

func OpenMachine(kv storage.KV) (*Machine, error) {
	if kv == nil {
		return nil, errors.New("consensus: nil machine storage")
	}
	m := &Machine{kv: kv, snapshot: machineSnapshot{Values: make(map[string][]byte)}}
	data, found, err := kv.Get(machineKey)
	if err != nil {
		return nil, fmt.Errorf("read state machine: %w", err)
	}
	if found {
		if err := json.Unmarshal(data, &m.snapshot); err != nil {
			return nil, fmt.Errorf("decode state machine: %w", err)
		}
		if m.snapshot.Values == nil {
			return nil, errors.New("consensus: invalid state machine snapshot")
		}
	}
	return m, nil
}

// Applied returns the last durably applied Raft log index.
func (m *Machine) Applied() uint64 { m.mu.Lock(); defer m.mu.Unlock(); return m.snapshot.Applied }

// Get returns a copy of the applied value.
func (m *Machine) Get(key []byte) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.snapshot.Values[base64.RawStdEncoding.EncodeToString(key)]
	return append([]byte(nil), value...), found
}

func (m *Machine) scan(start, end []byte) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var records []Record
	for encoded, value := range m.snapshot.Values {
		key, err := base64.RawStdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("decode stored key: %w", err)
		}
		if bytes.Compare(key, start) >= 0 && (len(end) == 0 || bytes.Compare(key, end) < 0) {
			records = append(records, Record{Key: key, Value: bytes.Clone(value)})
		}
	}
	slices.SortFunc(records, func(a, b Record) int { return bytes.Compare(a.Key, b.Key) })
	return records, nil
}

// Apply commits exactly the next log entry to the machine. The KV write stores
// the new state and index together, so a crash cannot apply a command twice.
func (m *Machine) Apply(index uint64, entry Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index != m.snapshot.Applied+1 || index == 0 {
		return errors.New("consensus: state machine index out of order")
	}
	next := machineSnapshot{Applied: index, Values: m.snapshot.Values}
	if len(entry.Data) > 0 {
		var command Command
		if err := json.Unmarshal(entry.Data, &command); err != nil {
			return fmt.Errorf("decode command: %w", err)
		}
		if _, err := EncodeCommand(command); err != nil {
			return err
		}
		next.Values = maps.Clone(m.snapshot.Values)
		key := base64.RawStdEncoding.EncodeToString(command.Key)
		if command.Delete {
			delete(next.Values, key)
		} else {
			next.Values[key] = command.Value
		}
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := m.kv.Put(machineKey, data); err != nil {
		return fmt.Errorf("persist state machine: %w", err)
	}
	m.snapshot = next
	return nil
}
