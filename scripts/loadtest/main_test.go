package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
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
	for p, want := range map[int]float64{50: 10, 95: 19, 99: 20} {
		if got := quantile(samples, p); got != want {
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
