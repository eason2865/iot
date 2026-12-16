package insights

import (
	"testing"
	"time"

	pb "iot/proto/core/v1"
)

func TestCivilDaysAndTariffs(t *testing.T) {
	for _, tc := range []struct {
		date  string
		hours int
		ones  int
	}{
		{"2026-03-08", 23, 1}, {"2026-11-01", 25, 2}, {"2026-11-02", 24, 1},
	} {
		start, end, err := siteDay(tc.date, "America/Los_Angeles")
		if err != nil || end.Sub(start) != time.Duration(tc.hours)*time.Hour || start.Hour() != 0 || end.Hour() != 0 {
			t.Fatal(start, end, err)
		}
		from := start.AddDate(0, 0, -historyDays)
		history := make([]*float64, start.Sub(from)/time.Hour)
		for i := range history {
			v := float64(slotHour(from, i, 60))
			history[i] = &v
		}
		values, base, err := predict(history, from, start, time.Hour, tc.hours)
		if err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if want := float64(slotHour(start, i, 60)); v != want || base[i] != want {
				t.Fatal(tc, i, v, base[i])
			}
		}
		st := &pb.StorageSettings{HourlyPrices: make([]float64, 24)}
		st.HourlyPrices[1] = 1
		if got := bill(values, make([]float64, len(values)), st, 60, start); got != float64(tc.ones) {
			t.Fatal(tc, got)
		}
	}
	for _, zone := range []string{"", "Local", "Bad/Zone", "../etc/passwd"} {
		if _, err := siteLocation(zone); err == nil {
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
		first, end, err := siteDay(tc.date, tc.zone)
		if err != nil || end.Sub(first) != time.Duration(tc.hours)*time.Hour || first.Add(-time.Second).Format(time.DateOnly) == tc.date {
			t.Fatal(tc, first, end, err)
		}
	}
	if _, _, err := siteDay("2011-12-30", "Pacific/Apia"); err == nil {
		t.Fatal("accepted a skipped date")
	}
}
