package demo

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"iot/internal/platform"
)

const ackRetryPageSize = 32

// Pending results do not expire. Confirmed results outlive the maximum
// command TTL (24h) so a duplicate cannot be re-evaluated as expired.
const confirmedRetention = 7 * 24 * time.Hour

// Tenant IDs cannot contain NUL. Separate buckets keep the retry cursor
// independent of the retained execution history.
type ackOutbox struct{ db *bolt.DB }

func (o ackOutbox) save(ack platform.CommandAckMessage) ([]byte, error) {
	body, err := json.Marshal(ack)
	if err != nil {
		return nil, err
	}
	err = o.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte(ack.TenantID))
		if err != nil {
			return err
		}
		key := []byte(ack.CommandID)
		old := b.Get(key)
		if old == nil {
			if history := tx.Bucket([]byte(ack.TenantID + "\x00results")); history != nil {
				old = history.Get(key)
			}
		}
		if old != nil {
			var recorded platform.CommandAckMessage
			if err := json.Unmarshal(old, &recorded); err != nil {
				return err
			}
			if recorded.DeviceID != ack.DeviceID {
				return fmt.Errorf("execution result belongs to another device: %s", ack.CommandID)
			}
			body = bytes.Clone(old)
		}
		return b.Put(key, body)
	})
	return body, err
}

func (o ackOutbox) confirm(tenant, device, id string) error {
	return o.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(tenant))
		if b == nil {
			return nil
		}
		raw := b.Get([]byte(id))
		if raw == nil {
			return nil
		}
		var ack platform.CommandAckMessage
		if err := json.Unmarshal(raw, &ack); err != nil {
			return err
		}
		if ack.DeviceID != device {
			return nil
		}
		history, err := tx.CreateBucketIfNotExists([]byte(tenant + "\x00results"))
		if err != nil {
			return err
		}
		expiry, err := tx.CreateBucketIfNotExists([]byte(tenant + "\x00expiry"))
		if err != nil {
			return err
		}
		now := time.Now()
		if err := pruneResults(history, expiry, now); err != nil {
			return err
		}
		key := []byte(id)
		if history.Get(key) == nil {
			if err := history.Put(key, bytes.Clone(raw)); err != nil {
				return err
			}
			deadline := binary.BigEndian.AppendUint64(nil, uint64(now.Add(confirmedRetention).UnixNano()))
			if err := expiry.Put(append(deadline, key...), nil); err != nil {
				return err
			}
		}
		return b.Delete(key)
	})
}

func (o ackOutbox) page(tenant, after string) ([]platform.CommandAckMessage, error) {
	var out []platform.CommandAckMessage
	err := o.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(tenant))
		if b == nil {
			return nil
		}
		c := b.Cursor()
		key, raw := c.Seek([]byte(after))
		if after != "" && string(key) == after {
			key, raw = c.Next()
		}
		for ; key != nil && len(out) < ackRetryPageSize; key, raw = c.Next() {
			var ack platform.CommandAckMessage
			if err := json.Unmarshal(raw, &ack); err != nil {
				return err
			}
			out = append(out, ack)
		}
		return nil
	})
	return out, err
}

// Bound cleanup per receipt, including after a long simulator shutdown.
func pruneResults(history, expiry *bolt.Bucket, now time.Time) error {
	c := expiry.Cursor()
	for range ackRetryPageSize {
		key, _ := c.First()
		if key == nil {
			return nil
		}
		if len(key) <= 8 {
			return fmt.Errorf("invalid execution history index")
		}
		if binary.BigEndian.Uint64(key) > uint64(now.UnixNano()) {
			return nil
		}
		if err := history.Delete(key[8:]); err != nil {
			return err
		}
		if err := c.Delete(); err != nil {
			return err
		}
	}
	return nil
}
