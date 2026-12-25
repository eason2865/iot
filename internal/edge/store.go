// Package edge stores a collector's validated profile and unacknowledged telemetry.
package edge

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"

	"iot/internal/contracts"
)

var (
	replayKey  = []byte("last_replayed")
	scanKey    = []byte("last_scanned")
	countKey   = []byte("count")
	profiles   = []byte("configuration")
	samples    = []byte("telemetry")
	profileKey = []byte("profile")
	ErrFull    = errors.New("edge queue full: sample not recorded")
)

type Store struct {
	db        *bolt.DB
	limit     int
	profileMu sync.Mutex
}

// Each identity and installation has its own file and exclusive writer.
// Queue order is independent of changes to the field device's clock.

func Open(dir string, binding []string, limit int) (*Store, error) {
	if limit < 1 {
		return nil, errors.New("edge queue capacity must be positive")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	identity, err := json.Marshal(binding)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("%x.db", sha256.Sum256(identity))
	db, err := bolt.Open(filepath.Join(dir, name), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{profiles, samples} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, limit: limit}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Profile() (contracts.AccessProfile, error) {
	var p contracts.AccessProfile
	err := s.db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(profiles).Get(profileKey)
		if data == nil {
			return errors.New("no validated access profile cached")
		}
		return json.Unmarshal(data, &p)
	})
	return p, err
}

func (s *Store) SetProfile(p *contracts.AccessProfile) error {
	var data []byte
	if p != nil {
		if err := p.Validate(); err != nil {
			return err
		}
		var err error
		data, err = json.Marshal(p)
		if err != nil {
			return err
		}
	}
	// Serialize profile writers while retaining the read-only fast path for
	// unchanged profiles. Sample appends need not wait for the comparison.
	s.profileMu.Lock()
	defer s.profileMu.Unlock()
	var unchanged bool
	err := s.db.View(func(tx *bolt.Tx) error {
		unchanged = bytes.Equal(data, tx.Bucket(profiles).Get(profileKey))
		return nil
	})
	if err != nil || unchanged {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(profiles)
		if p == nil {
			return b.Delete(profileKey)
		}
		return b.Put(profileKey, data)
	})
}

type Sample struct {
	Key      uint64
	Envelope contracts.Envelope
}

func count(b *bolt.Bucket) uint64 {
	if v := b.Get(countKey); v != nil {
		return binary.BigEndian.Uint64(v)
	}
	return 0
}

func (s *Store) Enqueue(env contracts.Envelope) (Sample, error) {
	data, err := json.Marshal(env)
	if err != nil {
		return Sample{}, err
	}
	sample := Sample{Envelope: env}
	err = s.db.Update(func(tx *bolt.Tx) error {
		meta, b := tx.Bucket(profiles), tx.Bucket(samples)
		n := count(meta)
		if n >= uint64(s.limit) {
			return ErrFull
		}
		id, err := b.NextSequence()
		if err != nil {
			return err
		}
		sample.Key = id
		if err = b.Put(binary.BigEndian.AppendUint64(nil, id), data); err != nil {
			return err
		}
		return meta.Put(countKey, binary.BigEndian.AppendUint64(nil, n+1))
	})
	return sample, err
}

// RecoveryBatches shares one bounded set of receipt checks between a rotating
// scan and the next MQTT retries. Selecting work advances only the scan cursor.
func (s *Store) RecoveryBatches(limit int, liveKey uint64) (checks, replay []Sample, err error) {
	if limit < 1 {
		return nil, nil, nil
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(profiles)
		scanned, attempted := meta.Get(scanKey), meta.Get(replayKey)
		scan, more, err := readWindow(tx, scanned, limit, liveKey)
		if err != nil {
			return err
		}
		checks, replay = scan, scan
		if !bytes.Equal(scanned, attempted) {
			replay, _, err = readWindow(tx, attempted, limit, liveKey)
			if err != nil {
				return err
			}
			checks = receiptChecks(scan, replay)
			if len(checks) > limit {
				// Both cursors must progress even when their windows are disjoint.
				retryCount := min(len(replay), max(limit/2, limit-len(scan)))
				replay = replay[:retryCount]
				scanCount := min(len(scan), limit-retryCount)
				more = more || scanCount < len(scan)
				scan = scan[:scanCount]
				checks = receiptChecks(scan, replay)
			}
		}
		if more && len(scan) > 0 {
			return meta.Put(scanKey, binary.BigEndian.AppendUint64(nil, scan[len(scan)-1].Key))
		}
		return meta.Delete(scanKey)
	})
	return checks, replay, err
}

func receiptChecks(scan, replay []Sample) []Sample {
	// Each window is an ordered, contiguous slice of the same queue snapshot.
	checks := scan[:len(scan):len(scan)]
	for _, s := range replay {
		if len(scan) == 0 || s.Key < scan[0].Key || s.Key > scan[len(scan)-1].Key {
			checks = append(checks, s)
		}
	}
	return checks
}

func readWindow(tx *bolt.Tx, after []byte, limit int, liveKey uint64) ([]Sample, bool, error) {
	cursor := tx.Bucket(samples).Cursor()
	k, v := cursor.First()
	if after != nil {
		k, v = cursor.Seek(after)
		if bytes.Equal(k, after) {
			k, v = cursor.Next()
		}
		if k == nil || binary.BigEndian.Uint64(k) == liveKey {
			k, v = cursor.First()
		}
	}
	var batch []Sample
	for k != nil && binary.BigEndian.Uint64(k) != liveKey {
		if len(batch) >= limit {
			return batch, true, nil
		}
		sample := Sample{Key: binary.BigEndian.Uint64(k)}
		if err := json.Unmarshal(v, &sample.Envelope); err != nil {
			return nil, false, err
		}
		batch = append(batch, sample)
		k, v = cursor.Next()
	}
	return batch, false, nil
}

func (s *Store) MarkReplayAttempt(key uint64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(profiles).Put(replayKey, binary.BigEndian.AppendUint64(nil, key))
	})
}

func (s *Store) Ack(confirmed []Sample) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(samples)
		meta := tx.Bucket(profiles)
		n := count(meta)
		for _, sample := range confirmed {
			key := binary.BigEndian.AppendUint64(nil, sample.Key)
			if b.Get(key) == nil {
				continue
			}
			if err := b.Delete(key); err != nil {
				return err
			}
			n--
		}
		return meta.Put(countKey, binary.BigEndian.AppendUint64(nil, n))
	})
}
