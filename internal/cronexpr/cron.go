package cronexpr

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Expr struct{ fields [5]string }

func Parse(s string) (*Expr, error) {
	f := strings.Fields(strings.TrimSpace(s))
	if len(f) != 5 {
		return nil, fmt.Errorf("cron must have 5 fields: minute hour day month weekday")
	}
	e := &Expr{}
	copy(e.fields[:], f)
	// validate with a representative scan
	specs := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 6}}
	for i := range f {
		if _, err := parseField(f[i], specs[i][0], specs[i][1]); err != nil {
			return nil, fmt.Errorf("field %d: %w", i+1, err)
		}
	}
	return e, nil
}

func (e *Expr) Match(t time.Time) bool {
	// minute, hour, and month must always match.
	checks := []struct {
		field int
		value int
		min   int
		max   int
	}{
		{0, t.Minute(), 0, 59},
		{1, t.Hour(), 0, 23},
		{3, int(t.Month()), 1, 12},
	}
	for _, c := range checks {
		set, _ := parseField(e.fields[c.field], c.min, c.max)
		if !set[c.value] {
			return false
		}
	}

	// Standard cron semantics: when both day-of-month and day-of-week are
	// restricted, either field may match. If one is "*", the other controls.
	dom, _ := parseField(e.fields[2], 1, 31)
	dow, _ := parseField(e.fields[4], 0, 6)
	domMatch := dom[t.Day()]
	dowMatch := dow[int(t.Weekday())]
	domAny := e.fields[2] == "*"
	dowAny := e.fields[4] == "*"
	switch {
	case domAny && dowAny:
		return true
	case domAny:
		return dowMatch
	case dowAny:
		return domMatch
	default:
		return domMatch || dowMatch
	}
}

func parseField(s string, min, max int) (map[int]bool, error) {
	out := map[int]bool{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty item")
		}
		step := 1
		base := part
		if strings.Contains(part, "/") {
			p := strings.Split(part, "/")
			if len(p) != 2 {
				return nil, fmt.Errorf("invalid step %q", part)
			}
			base = p[0]
			n, err := strconv.Atoi(p[1])
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("invalid step %q", p[1])
			}
			step = n
		}
		start, end := min, max
		switch {
		case base == "*":
		case strings.Contains(base, "-"):
			p := strings.Split(base, "-")
			if len(p) != 2 {
				return nil, fmt.Errorf("invalid range %q", base)
			}
			a, err1 := strconv.Atoi(p[0])
			b, err2 := strconv.Atoi(p[1])
			if err1 != nil || err2 != nil {
				return nil, fmt.Errorf("invalid range %q", base)
			}
			start, end = a, b
		default:
			n, err := strconv.Atoi(base)
			if err != nil {
				return nil, fmt.Errorf("invalid number %q", base)
			}
			start, end = n, n
		}
		if start < min || end > max || start > end {
			return nil, fmt.Errorf("value/range %d-%d outside %d-%d", start, end, min, max)
		}
		for i := start; i <= end; i += step {
			out[i] = true
		}
	}
	return out, nil
}
