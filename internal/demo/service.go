package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/instrument"
	"iot/internal/observability"
)

type ManagementAPI interface {
	CreateTenant(ctx context.Context, id, name string) error
	CreateDevice(ctx context.Context, tenantID, deviceID, productID string) error
	CreateCommand(ctx context.Context, tenantID, deviceID string, payload json.RawMessage) (command.Record, error)
}

type Bus interface {
	Publish(topic string, payload []byte) error
	Subscribe(topic string, handler func(topic string, payload []byte)) error
	Close() error
}

type BusFactory interface {
	NewClient(ctx context.Context, tenantID string) (Bus, error)
}

type Config struct {
	TenantCount       int
	DevicesPerTenant  int
	TenantPrefix      string
	ProductID         string
	TickInterval      time.Duration
	TelemetryBurstMin int
	TelemetryBurstMax int
	CommandBurstMin   int
	CommandBurstMax   int
	Metrics           *instrument.Metrics
}

type Service struct {
	outbox        ackOutbox
	cfg           Config
	managementAPI ManagementAPI
	factory       BusFactory
	rng           *rand.Rand
	metrics       *instrument.Metrics

	mu      sync.RWMutex
	tenants []demoTenant
	agents  map[string]*tenantAgent
}

type demoTenant struct {
	ID      string
	Name    string
	Devices []demoDevice
}

type demoDevice struct {
	TenantID  string
	DeviceID  string
	ProductID string
}

type tenantAgent struct {
	outbox   ackOutbox
	cursor   string
	tenantID string
	bus      Bus
	devices  []string
	metrics  *instrument.Metrics
}

func newService(cfg Config, outbox ackOutbox, managementAPI ManagementAPI, factory BusFactory, rng *rand.Rand) *Service {
	cfg = normalizeConfig(cfg)
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	return &Service{
		outbox:        outbox,
		cfg:           cfg,
		managementAPI: managementAPI,
		factory:       factory,
		rng:           rng,
		metrics:       cfg.Metrics,
		agents:        map[string]*tenantAgent{},
	}
}

// closeAgents releases buses whose agents were built but never installed,
// after a topology build failure discarded them.
func closeAgents(agents map[string]*tenantAgent) {
	for _, agent := range agents {
		if agent.bus != nil {
			_ = agent.bus.Close()
		}
	}
}

func (s *Service) EnsureTopology(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Only skip when both halves of the topology are ready: if a previous run
	// failed after storing tenants but before creating agents (or vice versa),
	// the retry must rebuild instead of being permanently short-circuited.
	// Without a bus factory there are no agents to wait for.
	if len(s.tenants) > 0 && (s.factory == nil || len(s.agents) > 0) {
		return nil
	}

	// Build into local slices and only assign to the service once every step
	// succeeded, so a mid-way failure leaves no partial topology behind.
	tenants := make([]demoTenant, 0, s.cfg.TenantCount)
	for ti := 0; ti < s.cfg.TenantCount; ti++ {
		tenantID := fmt.Sprintf("%s-tenant-%d", s.cfg.TenantPrefix, ti)
		tenant := demoTenant{
			ID:   tenantID,
			Name: fmt.Sprintf("Demo Tenant %d", ti+1),
		}
		tenantCtx := observability.ContextWithRequestID(ctx, observability.NewRequestID())
		if s.managementAPI != nil {
			if err := s.managementAPI.CreateTenant(tenantCtx, tenant.ID, tenant.Name); err != nil {
				if s.metrics != nil {
					s.metrics.IncDemo("topology", "error")
				}
				return err
			}
		}
		if s.metrics != nil {
			s.metrics.IncDemo("topology", "ok")
		}

		for di := 0; di < s.cfg.DevicesPerTenant; di++ {
			deviceID := fmt.Sprintf("%s-device-%d-%d", s.cfg.TenantPrefix, ti, di)
			dev := demoDevice{
				TenantID:  tenantID,
				DeviceID:  deviceID,
				ProductID: s.cfg.ProductID,
			}
			tenant.Devices = append(tenant.Devices, dev)
			if s.managementAPI != nil {
				deviceCtx := observability.ContextWithRequestID(ctx, observability.NewRequestID())
				if err := s.managementAPI.CreateDevice(deviceCtx, dev.TenantID, dev.DeviceID, dev.ProductID); err != nil {
					if s.metrics != nil {
						s.metrics.IncDemo("topology", "error")
					}
					return err
				}
			}
			if s.metrics != nil {
				s.metrics.IncDemo("topology", "ok")
			}
		}

		tenants = append(tenants, tenant)
	}

	agents := make(map[string]*tenantAgent, len(tenants))
	for _, tenant := range tenants {
		if s.factory == nil {
			continue
		}
		bus, err := s.factory.NewClient(ctx, tenant.ID)
		if err != nil {
			closeAgents(agents)
			return err
		}
		agent := &tenantAgent{
			outbox:   s.outbox,
			tenantID: tenant.ID,
			bus:      bus,
			devices:  make([]string, 0, len(tenant.Devices)),
			metrics:  s.metrics,
		}
		for _, dev := range tenant.Devices {
			agent.devices = append(agent.devices, dev.DeviceID)
		}
		if err := agent.subscribe(); err != nil {
			_ = bus.Close()
			closeAgents(agents)
			return err
		}
		agents[tenant.ID] = agent
	}

	s.tenants = tenants
	s.agents = agents
	if s.metrics != nil {
		totalDevices := 0
		for _, tenant := range s.tenants {
			totalDevices += len(tenant.Devices)
		}
		s.metrics.SetDemoTopology(len(s.tenants), totalDevices, len(s.agents))
	}

	return nil
}

func (s *Service) EmitTelemetry(ctx context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.tenants) == 0 {
		return nil
	}
	tenant := s.tenants[s.rng.Intn(len(s.tenants))]
	if len(tenant.Devices) == 0 {
		return nil
	}
	device := tenant.Devices[s.rng.Intn(len(tenant.Devices))]

	topic, err := contracts.BuildTelemetryTopic(tenant.ID, device.DeviceID)
	if err != nil {
		if s.metrics != nil {
			s.metrics.IncDemo("telemetry", "error")
		}
		return err
	}
	payload := map[string]any{
		"msgId":    fmt.Sprintf("demo-%d", time.Now().UnixNano()),
		"tenantId": tenant.ID,
		"deviceId": device.DeviceID,
		"ts":       time.Now().UnixMilli(),
		"type":     "telemetry",
		"version":  "v1",
		"payload": map[string]any{
			"temp":  20 + s.rng.Intn(10),
			"noise": s.rng.Intn(1000),
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	agent := s.agents[tenant.ID]
	if agent == nil || agent.bus == nil {
		return nil
	}
	if err := agent.bus.Publish(topic, body); err != nil {
		if s.metrics != nil {
			s.metrics.IncDemo("telemetry", "error")
		}
		return err
	}
	if s.metrics != nil {
		s.metrics.IncDemo("telemetry", "ok")
	}
	return nil
}

func (s *Service) EmitCommand(ctx context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.tenants) == 0 {
		return nil
	}
	tenant := s.tenants[s.rng.Intn(len(s.tenants))]
	if len(tenant.Devices) == 0 {
		return nil
	}
	device := tenant.Devices[s.rng.Intn(len(tenant.Devices))]
	if s.managementAPI == nil {
		return nil
	}
	payload := json.RawMessage(fmt.Sprintf(`{"switch":"toggle","nonce":%d}`, s.rng.Int63()))
	commandCtx := observability.ContextWithRequestID(ctx, observability.NewRequestID())
	_, err := s.managementAPI.CreateCommand(commandCtx, tenant.ID, device.DeviceID, payload)
	if err != nil {
		if s.metrics != nil {
			s.metrics.IncDemo("command", "error")
		}
		return err
	}
	if s.metrics != nil {
		s.metrics.IncDemo("command", "ok")
	}
	return nil
}

func (s *Service) Run(ctx context.Context) error {
	if err := s.waitForTopology(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()

	var retries sync.WaitGroup
	retries.Go(func() { s.runAckRetries(ctx) })
	defer retries.Wait()

	s.runBurst(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.runBurst(ctx)
		}
	}
}

func (s *Service) runAckRetries(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, agent := range s.agents {
				if ctx.Err() != nil {
					return
				}
				if err := agent.retryAcks(ctx); err != nil && ctx.Err() == nil {
					log.Printf("demo retry ack: %v", err)
				}
			}
		}
	}
}

func (s *Service) waitForTopology(ctx context.Context) error {
	backoff := 500 * time.Millisecond
	for {
		if err := s.EnsureTopology(ctx); err != nil {
			log.Printf("demo topology not ready: %v", err)
		} else {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (s *Service) runBurst(ctx context.Context) {
	telemetryBurst := burstInRange(s.rng, s.cfg.TelemetryBurstMin, s.cfg.TelemetryBurstMax)
	commandBurst := burstInRange(s.rng, s.cfg.CommandBurstMin, s.cfg.CommandBurstMax)

	for i := 0; i < telemetryBurst; i++ {
		if ctx.Err() != nil {
			return
		}
		if err := s.EmitTelemetry(ctx); err != nil {
			log.Printf("demo telemetry error: %v", err)
		}
	}
	for i := 0; i < commandBurst; i++ {
		if ctx.Err() != nil {
			return
		}
		if err := s.EmitCommand(ctx); err != nil {
			log.Printf("demo command error: %v", err)
		}
	}
}

func burstInRange(rng *rand.Rand, min, max int) int {
	if min < 1 {
		min = 1
	}
	if max < min {
		max = min
	}
	if max == min {
		return min
	}
	return min + rng.Intn(max-min+1)
}

func normalizeConfig(cfg Config) Config {
	if cfg.TenantCount <= 0 {
		cfg.TenantCount = 3
	}
	if cfg.DevicesPerTenant <= 0 {
		cfg.DevicesPerTenant = 10
	}
	if strings.TrimSpace(cfg.TenantPrefix) == "" {
		cfg.TenantPrefix = "demo"
	}
	if strings.TrimSpace(cfg.ProductID) == "" {
		cfg.ProductID = "product-demo"
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 250 * time.Millisecond
	}
	if cfg.TelemetryBurstMin <= 0 {
		cfg.TelemetryBurstMin = 1
	}
	if cfg.TelemetryBurstMax < cfg.TelemetryBurstMin {
		cfg.TelemetryBurstMax = cfg.TelemetryBurstMin
	}
	if cfg.CommandBurstMin <= 0 {
		cfg.CommandBurstMin = 1
	}
	if cfg.CommandBurstMax < cfg.CommandBurstMin {
		cfg.CommandBurstMax = cfg.CommandBurstMin
	}
	return cfg
}

func (a *tenantAgent) subscribe() error {
	if a == nil || a.bus == nil {
		return nil
	}
	topic, err := contracts.BuildTenantCommandTopicFilter(a.tenantID)
	if err != nil {
		return err
	}
	if err := a.bus.Subscribe("tenant/"+a.tenantID+"/device/+/ack-receipt", func(topic string, body []byte) {
		tenant, device, suffix, ok := contracts.ParseDeviceTopic(topic)
		var receipt contracts.CommandReceipt
		if !ok || tenant != a.tenantID || suffix != contracts.TopicSuffixAckReceipt || json.Unmarshal(body, &receipt) != nil || receipt.CommandID == "" {
			return
		}
		if err := a.outbox.confirm(tenant, device, receipt.CommandID); err != nil {
			log.Printf("demo confirm ack: %v", err)
		}
	}); err != nil {
		return err
	}
	return a.bus.Subscribe(topic, func(topic string, payload []byte) {
		var downlink command.Downlink
		if err := json.Unmarshal(payload, &downlink); err != nil {
			return
		}
		tenant, device, _, ok := contracts.ParseDeviceTopic(topic)
		if !ok || tenant != a.tenantID || tenant != downlink.TenantID || device != downlink.DeviceID || downlink.ID == "" {
			return
		}
		ackTopic, err := contracts.BuildAckTopic(downlink.TenantID, downlink.DeviceID)
		if err != nil {
			if a.metrics != nil {
				a.metrics.IncDemo("ack", "error")
			}
			return
		}
		ack := command.AckMessage{
			CommandID: downlink.ID,
			TenantID:  downlink.TenantID,
			DeviceID:  downlink.DeviceID,
			Status:    "acked",
		}
		if !downlink.ExpiresAt.IsZero() && !time.Now().Before(downlink.ExpiresAt) {
			ack.Status = "failed"
			ack.ErrorCode = "COMMAND_EXPIRED"
		}
		body, err := a.outbox.save(ack)
		if err != nil {
			if a.metrics != nil {
				a.metrics.IncDemo("ack", "error")
			}
			return
		}
		if err := a.bus.Publish(ackTopic, body); err != nil {
			if a.metrics != nil {
				a.metrics.IncDemo("ack", "error")
			}
			return
		}
		if a.metrics != nil {
			a.metrics.IncDemo("ack", "ok")
		}
	})
}

func (a *tenantAgent) retryAcks(ctx context.Context) error {
	rows, err := a.outbox.page(a.tenantID, a.cursor)
	if err != nil {
		return err
	}
	for _, ack := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		a.cursor = ack.CommandID
		topic, err := contracts.BuildAckTopic(a.tenantID, ack.DeviceID)
		if err != nil {
			return err
		}
		body, err := json.Marshal(ack)
		if err != nil {
			return err
		}
		if err := a.bus.Publish(topic, body); err != nil {
			return err
		}
	}
	if len(rows) < ackRetryPageSize {
		a.cursor = ""
	}
	return nil
}

func topicMatches(pattern, topic string) bool {
	pParts := strings.Split(pattern, "/")
	tParts := strings.Split(topic, "/")
	if len(pParts) != len(tParts) {
		return false
	}
	for i := range pParts {
		switch pParts[i] {
		case "+":
			continue
		default:
			if pParts[i] != tParts[i] {
				return false
			}
		}
	}
	return true
}
