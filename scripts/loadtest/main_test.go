package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRampIncludesCapExactlyOnce(t *testing.T) {
	for _, tc := range []struct {
		max  int
		want []int
	}{
		{0, nil}, {1, []int{1}}, {100, []int{50, 100}}, {175, []int{50, 100, 175}}, {500, []int{50, 100, 250, 500}},
	} {
		if got := ramp(tc.max, 50, 100, 250); !slices.Equal(got, tc.want) {
			t.Errorf("max=%d got %v", tc.max, got)
		}
	}
}

func TestNearestRankMilliseconds(t *testing.T) {
	samples := make([]time.Duration, 20)
	for i := range samples {
		samples[i] = time.Duration(i+1) * time.Millisecond
	}
	slices.Reverse(samples)
	before := slices.Clone(samples)
	d := summarize(samples)
	if !slices.Equal(samples, before) {
		t.Fatal("mutated input")
	}
	for p, want := range map[int]float64{50: 10, 95: 19, 99: 20} {
		if got := d.quantile(p); got != want {
			t.Errorf("p%d=%f, want %f", p, got, want)
		}
	}
}

func TestRequestRejectsUnrelatedOrMissingResults(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			w.Write([]byte(`{"tenantId":"a","deviceId":"d"}`))
		case "/commands":
			w.Write([]byte(`{}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	f := fleet{http: srv.Client()}
	m := &meter{path: srv.URL, id: "d", tenant: "b"}
	if _, err := f.request(t.Context(), m, false); err == nil {
		t.Fatal("accepted status of another tenant")
	}
	m.tenant = "a"
	if _, err := f.request(t.Context(), m, false); err != nil {
		t.Fatal(err)
	}
	if _, err := f.request(t.Context(), m, true); err == nil {
		t.Fatal("accepted command without ID")
	}
}

func TestRunTimeoutIncludesVerificationWindows(t *testing.T) {
	for duration, windows := range map[time.Duration]int{0: 0, 30 * time.Second: 1, 31 * time.Second: 2, 24 * time.Hour: 2880} {
		want := 30*time.Minute + duration + time.Duration(windows)*5*time.Second
		if got := runTimeout(duration); got != want {
			t.Errorf("duration=%s timeout=%s want=%s", duration, got, want)
		}
	}
}

// A reused connection may close after command creation but before any reply.
// Retry must keep the key, while the next scheduled operation gets a new key.
func TestCommandLostResponse(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Write([]byte(`{"tenantId":"a","deviceId":"d"}`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != `{"payload":{"switch":"toggle"}}` {
			t.Errorf("unexpected body %s error %v", body, err)
		}
		mu.Lock()
		defer mu.Unlock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if len(keys) == 1 {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		w.Write([]byte(`{"id":"accepted"}`))
	}))
	defer srv.Close()
	f := fleet{http: srv.Client()}
	m := &meter{path: srv.URL, tenant: "a", id: "d"}
	if _, err := f.request(t.Context(), m, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := f.request(t.Context(), m, true); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if f.commandRetries.Load() != 1 {
		t.Fatal("lost response retry was not counted")
	}
	if len(keys) != 3 || keys[0] == "" || keys[0] != keys[1] || keys[1] == keys[2] {
		t.Fatalf("submission keys %v", keys)
	}
}

func TestMixedBudgetRetainsFailures(t *testing.T) {
	bad := [3]bool{true, true, false}
	var normal mixedBudget
	if normal.observe(bad) == nil {
		t.Fatal("default run continued")
	}
	b := mixedBudget{soak: true}
	if b.observe(bad) != nil || b.observe(bad) != nil || b.observe([3]bool{}) != nil || b.result() == nil {
		t.Fatal("isolated violations must be retained until the final verdict")
	}
	if b.observe(bad) != nil || b.observe(bad) != nil || b.observe(bad) != nil || b.violations != 5 || b.consecutive != 3 || b.result() == nil {
		t.Fatal("all slow windows must count towards the failed verdict")
	}
}

func TestSoakRetriesTimeoutWithSameCommand(t *testing.T) {
	var calls atomic.Int32
	keys := make(chan string, 3)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) != `{"payload":{"switch":"toggle"}}` {
			t.Errorf("body=%s", body)
		}
		keys <- r.Header.Get("Idempotency-Key")
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusGatewayTimeout)
		case 2:
			w.Write([]byte(`{"id":"ok"}`))
		default:
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer srv.Close()
	f := fleet{soak: true, http: srv.Client()}
	m := &meter{path: srv.URL}
	id, err := f.request(t.Context(), m, true)
	if err != nil || id != "ok" || f.httpRetries.Load() != 1 || f.commandRetries.Load() != 0 {
		t.Fatalf("id=%s err=%v", id, err)
	}
	if key := <-keys; key == "" || key != <-keys {
		t.Fatal("changed idempotency key")
	}
	if _, err := f.request(t.Context(), m, true); err == nil || calls.Load() != 3 {
		t.Fatal("retried conflict")
	}
}

func TestClockStepUsesObservationAsUpperBound(t *testing.T) {
	now := time.Now()
	o := offer{start: now, lag: time.Millisecond}
	observed := now.Add(10 * time.Second)
	got, done, bound := observedLatency(o, now.Add(time.Millisecond), now.Add(-4*time.Millisecond), observed)
	if !bound || got != 2*time.Millisecond || done != 10*time.Second+o.lag {
		t.Fatalf("clock step: %s %s %t", got, done, bound)
	}
	got, done, bound = observedLatency(o, now.Add(time.Millisecond), now.Add(3*time.Millisecond), observed)
	if bound || got != 2*time.Millisecond || done != 4*time.Millisecond {
		t.Fatalf("normal: %s %s %t", got, done, bound)
	}
}

func TestReaderRotationAcrossWindows(t *testing.T) {
	f := fleet{meters: make([]*meter, 10000)}
	for i := range f.meters {
		f.meters[i] = &meter{}
	}
	for window := range 5 {
		for j := range 2800 {
			if f.nextReaderDevice() != f.meters[(window*2800+j)%10000] {
				t.Fatal("rotation reset")
			}
		}
	}
}
func TestStatusChecksFrameAndRetriesTruncation(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n <= 2 {
			w.Header().Set("Content-Length", "100")
		}
		io.WriteString(w, `{"tenantId":"a","deviceId":"d"}`)
		if n == 4 {
			io.WriteString(w, "{}")
		}
	}))
	defer srv.Close()
	f := fleet{http: srv.Client()}
	m := &meter{tenant: "a", id: "d", path: srv.URL}
	if _, err := f.request(t.Context(), m, false); err == nil {
		t.Fatal("short body accepted")
	}
	f.soak = true
	if _, err := f.request(t.Context(), m, false); err != nil || calls.Load() != 3 || f.httpRetries.Load() != 1 {
		t.Fatalf("retry %v calls %d", err, calls.Load())
	}
	if _, err := f.request(t.Context(), m, false); err == nil || calls.Load() != 4 {
		t.Fatal("trailing value accepted or retried")
	}
}
