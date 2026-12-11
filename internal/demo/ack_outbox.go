package demo

import (
	"bytes"
	"encoding/json"
	"fmt"

	bolt "go.etcd.io/bbolt"
	"iot/internal/platform"
)

const ackRetryPageSize = 32

// One bucket per simulated tenant. Keys are ordered command IDs, so a bounded
// sweep can resume after its last attempt without holding a transaction over MQTT.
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
		if old := b.Get(key); old != nil && !bytes.Equal(old, body) {
			return fmt.Errorf("execution result already recorded for %s", ack.CommandID)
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
		return b.Delete([]byte(id))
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
