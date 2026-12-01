package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"

	"iot/internal/contracts"
	"iot/internal/edge"
	"iot/internal/protocol/modbus"
)

func (c *collector) profile(ctx context.Context) (p contracts.AccessProfile, online bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.profileURL, nil)
	if err != nil {
		return p, false, err
	}
	req.SetBasicAuth(c.tenant, c.secret)
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return p, false, ctx.Err()
		}
		return c.offlineProfile(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cause := fmt.Errorf("access profile HTTP %d", resp.StatusCode)
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout {
			return c.offlineProfile(cause)
		}
		return p, false, errors.Join(cause, c.store.SetProfile(nil))
	}
	const maxSize = 32 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return c.offlineProfile(err)
	}
	if len(data) > maxSize {
		err = errors.New("access profile too large")
	} else {
		err = json.Unmarshal(data, &p)
	}
	if err == nil {
		err = p.Validate()
	}
	if err == nil && p.Protocol != contracts.ProtocolModbusTCP {
		err = errors.New("device is not configured for modbus-tcp")
	}
	if err != nil {
		return p, false, errors.Join(err, c.store.SetProfile(nil))
	}
	return p, true, c.store.SetProfile(&p)
}

func (c *collector) offlineProfile(cause error) (contracts.AccessProfile, bool, error) {
	cached, err := c.store.Profile()
	if err != nil {
		return cached, false, errors.Join(cause, err)
	}
	return cached, false, nil
}

func (c *collector) sample(ctx context.Context, profile contracts.AccessProfile) (contracts.Envelope, error) {
	values, err := modbus.Read(ctx, c.endpoint, profile)
	if err != nil {
		return contracts.Envelope{}, err
	}
	payload, err := json.Marshal(values)
	if err != nil {
		return contracts.Envelope{}, err
	}
	env := contracts.Envelope{
		MsgID: uuid.NewString(), Ts: time.Now().UnixMilli(),
		TenantID: c.tenant, DeviceID: c.device, ProductID: profile.ProductID,
		Type: "telemetry", Version: "v1", Payload: payload,
	}
	if err := contracts.ValidateEnvelope(env); err != nil {
		return contracts.Envelope{}, err
	}
	return env, nil
}

func (c *collector) deliver(ctx context.Context, s edge.Sample, backfill bool) error {
	env := s.Envelope
	env.Backfill = backfill
	body, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if !c.mqtt.IsConnected() {
		if err := wait(ctx, c.mqtt.Connect()); err != nil {
			return fmt.Errorf("connect MQTT: %w", err)
		}
	}
	if err := wait(ctx, c.mqtt.Publish(c.topic, 1, false, body)); err != nil {
		c.mqtt.Disconnect(0)
		return fmt.Errorf("publish telemetry: %w", err)
	}
	return c.store.Ack(s)
}

func (c *collector) drain(ctx context.Context, limit int) error {
	for range limit {
		if err := ctx.Err(); err != nil {
			return err
		}
		sample, ok, err := c.store.Oldest()
		if err != nil || !ok {
			return err
		}
		if err := c.deliver(ctx, sample, true); err != nil {
			return err
		}
	}
	return nil
}

func (c *collector) collect(ctx context.Context) error {
	profile, online, err := c.profile(ctx)
	if err != nil {
		return err
	}
	env, readErr := c.sample(ctx, profile)
	if readErr == nil {
		pending, err := c.store.Enqueue(env)
		if errors.Is(err, edge.ErrFull) && online {
			if drainErr := c.drain(ctx, 1); drainErr != nil {
				return errors.Join(edge.ErrFull, drainErr)
			}
			pending, err = c.store.Enqueue(env)
		}
		if err != nil {
			return err
		}
		if !online {
			return errors.New("sample persisted offline; waiting for access service")
		}
		if err = c.deliver(ctx, pending, false); err != nil {
			return err
		}
	}
	if online {
		return errors.Join(readErr, c.drain(ctx, 128))
	}
	return readErr
}

func wait(ctx context.Context, token mqtt.Token) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
		return token.Error()
	}
}
