package domain

import (
	"testing"
	"time"
)

func TestCivilDaysAndTariffs(t *testing.T) {
	for _, tc := range []struct {
		date  string
		hours int
		ones  int
	}{
		{"2026-03-08", 23, 1}, {"2026-11-01", 25, 2}, {"2026-11-02", 24, 1},
	} {
		start, end, err := SiteDay(tc.date, "America/Los_Angeles")
		if err != nil || end.Sub(start) != time.Duration(tc.hours)*time.Hour || start.Hour() != 0 || end.Hour() != 0 {
			t.Fatal(start, end, err)
		}
		window, err := Window(tc.date, "America/Los_Angeles", 60, start)
		if err != nil {
			t.Fatal(err)
		}
		from := window.From
		history := make([]*float64, start.Sub(from)/time.Hour)
		for i := range history {
			v := float64(slotHour(from, i, 60))
			history[i] = &v
		}
		values, base, err := window.Predict(history)
		if err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if want := float64(slotHour(start, i, 60)); v != want || base[i] != want {
				t.Fatal(tc, i, v, base[i])
			}
		}
		st := &StorageSettings{Tariff: Tariff{HourlyPrices: make([]float64, 24)}}
		st.HourlyPrices[1] = 1
		if got := st.bill(values, make([]float64, len(values)), 60, start); got != float64(tc.ones) {
			t.Fatal(tc, got)
		}
	}
	for _, zone := range []string{"", "Local", "Bad/Zone", "../etc/passwd"} {
		if _, err := SiteLocation(zone); err == nil {
			t.Fatal(zone)
		}
	}
}

func TestMidnightTransitions(t *testing.T) {
	for _, tc := range []struct {
		zone, date string
		hours      int
	}{
		{"America/Sao_Paulo", "2018-11-04", 23},
		{"America/Havana", "2024-11-03", 25},
	} {
		first, end, err := SiteDay(tc.date, tc.zone)
		if err != nil || end.Sub(first) != time.Duration(tc.hours)*time.Hour || first.Add(-time.Second).Format(time.DateOnly) == tc.date {
			t.Fatal(tc, first, end, err)
		}
	}
	if _, _, err := SiteDay("2011-12-30", "Pacific/Apia"); err == nil {
		t.Fatal("accepted a skipped date")
	}
}
