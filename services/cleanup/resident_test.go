package tetralcleanup

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestResidentRunsEachPassAtStartAndThenOnlyOnItsOwnTick(t *testing.T) {
	ticks := map[time.Duration]chan time.Time{time.Minute: make(chan time.Time), time.Hour: make(chan time.Time)}
	waiting := make(chan time.Duration, 4)
	passes := make(chan string, 4)
	resident := Resident{
		PhasesInterval: time.Minute,
		DrivesInterval: time.Hour,
		Phases:         func(context.Context) error { passes <- "phases"; return nil },
		Drives:         func(context.Context) error { passes <- "drives"; return nil },
		After: func(every time.Duration) <-chan time.Time {
			waiting <- every
			return ticks[every]
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		resident.Run(ctx)
	}()
	settle := func() []string {
		t.Helper()
		var got []string
		for range 2 {
			select {
			case pass := <-passes:
				got = append(got, pass)
			case every := <-waiting:
				got = append(got, fmt.Sprintf("waits %s", every))
			case <-time.After(10 * time.Second):
				t.Fatalf("the resident loop stalled after %v", got)
			}
		}
		slices.Sort(got)
		return got
	}
	tick := func(every time.Duration) {
		t.Helper()
		select {
		case ticks[every] <- time.Now():
		case <-time.After(10 * time.Second):
			t.Fatalf("no loop waits on the %s tick", every)
		}
	}
	var transcript [][]string
	transcript = append(transcript, append(settle(), settle()...))
	tick(time.Minute)
	transcript = append(transcript, settle())
	tick(time.Minute)
	transcript = append(transcript, settle())
	tick(time.Hour)
	transcript = append(transcript, settle())
	cancel()
	<-done
	select {
	case pass := <-passes:
		t.Fatalf("a %s pass ran after the stop", pass)
	default:
	}
	slices.Sort(transcript[0])
	want := [][]string{
		{"drives", "phases", "waits 1h0m0s", "waits 1m0s"},
		{"phases", "waits 1m0s"},
		{"phases", "waits 1m0s"},
		{"drives", "waits 1h0m0s"},
	}
	if fmt.Sprint(transcript) != fmt.Sprint(want) {
		t.Fatalf("passes and waits per tick = %v; want %v", transcript, want)
	}
}
