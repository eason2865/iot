package insights

import (
	"strings"
	"time"
	_ "time/tzdata" // The service images are built FROM scratch.
)

func siteLocation(name string) (*time.Location, error) {
	if name == "" || name == "Local" || len(name) > 100 || strings.Contains(name, "..") {
		return nil, bad("无效的 IANA 时区")
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, bad("无效的 IANA 时区")
	}
	return loc, nil
}

// A civil day can start after a midnight gap. Resolve both boundaries
// independently so a shift on one date never moves the next day's start.
func siteDay(date, name string) (time.Time, time.Time, error) {
	loc, err := siteLocation(name)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	d, err := time.Parse(time.DateOnly, date)
	if err != nil {
		return time.Time{}, time.Time{}, bad("日期无效")
	}
	start, end := dayStart(d, loc), dayStart(d.AddDate(0, 0, 1), loc)
	if start.Format(time.DateOnly) != date || !end.After(start) {
		return time.Time{}, time.Time{}, bad("日期无效")
	}
	return start, end, nil
}

func dayStart(d time.Time, loc *time.Location) time.Time {
	y, m, day := d.Date()
	at := time.Date(y, m, day, 0, 0, 0, 0, loc)
	if at.Format(time.DateOnly) < d.Format(time.DateOnly) {
		_, at = at.ZoneBounds()
	}
	// Some zones turn the clock back at 01:00 to a second midnight.
	if transition, _ := at.ZoneBounds(); !transition.IsZero() && transition.Equal(at) {
		_, prev := at.Add(-time.Second).Zone()
		_, current := at.Zone()
		earlier := at.Add(time.Duration(current-prev) * time.Second)
		if earlier.Before(at) && earlier.Day() == day && earlier.Hour() == 0 && earlier.Minute() == 0 {
			return earlier
		}
	}
	return at
}

func calendarDate(t time.Time) time.Time {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func slotHour(start time.Time, i, minutes int) int {
	return start.Add(time.Duration(i*minutes) * time.Minute).Hour()
}
