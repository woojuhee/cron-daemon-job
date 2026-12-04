package cronexpr

import (
	"testing"
	"time"
)

func TestMatchDaily(t *testing.T) {
	e, err := Parse("0 3 * * *")
	if err != nil {
		t.Fatal(err)
	}
	yes := time.Date(2026, 9, 10, 3, 0, 0, 0, time.UTC)
	no := time.Date(2026, 9, 10, 3, 1, 0, 0, time.UTC)
	if !e.Match(yes) {
		t.Fatal("expected match")
	}
	if e.Match(no) {
		t.Fatal("unexpected match")
	}
}

func TestStepAndList(t *testing.T) {
	e, err := Parse("*/15 1,3,5 * * *")
	if err != nil {
		t.Fatal(err)
	}
	if !e.Match(time.Date(2026, 9, 10, 3, 30, 0, 0, time.UTC)) {
		t.Fatal("expected step/list match")
	}
	if e.Match(time.Date(2026, 9, 10, 4, 30, 0, 0, time.UTC)) {
		t.Fatal("unexpected hour match")
	}
}

func TestInvalid(t *testing.T) {
	if _, err := Parse("61 3 * * *"); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestDayOfMonthOrWeekday(t *testing.T) {
	e, err := Parse("0 3 1 * 4") // 1st of month OR Thursday
	if err != nil {
		t.Fatal(err)
	}
	thursday := time.Date(2026, 9, 10, 3, 0, 0, 0, time.UTC)
	if !e.Match(thursday) {
		t.Fatal("expected weekday OR match")
	}
}
