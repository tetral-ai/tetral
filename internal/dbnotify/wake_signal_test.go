package dbnotify

import (
	"context"
	"testing"
	"testing/synctest"
)

type waitEnded struct {
	Reads int
	Err   error
}

func TestAWaitReadsAgainForAWakeThatCameWhileItReadAndWaitsForTheNextOneOtherwise(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		signal := NewWakeSignal()
		reads := 0
		ended := make(chan waitEnded, 1)
		go func() {
			err := signal.Until(ctx, func() bool {
				reads++
				if reads == 1 {
					signal.Broadcast()
				}
				return reads == 3
			})
			ended <- waitEnded{reads, err}
		}()
		synctest.Wait()
		select {
		case early := <-ended:
			t.Fatalf("the wait ended after %d reads with %v; want it waiting after its second read: nothing woke it since", early.Reads, early.Err)
		default:
		}
		if reads != 2 {
			t.Fatalf("with every goroutine at rest the wait has read %d times; want 2: the wake that came while it read the first time makes it read again", reads)
		}
		signal.Broadcast()
		synctest.Wait()
		select {
		case got := <-ended:
			if want := (waitEnded{3, nil}); got != want {
				t.Fatalf("the wait ended as %+v; want %+v", got, want)
			}
		default:
			t.Fatalf("the wait still waits after %d reads and a second wake; want it ended at its third read", reads)
		}
	})
}

func TestAWaitEndsWithItsCallersEndAndReadsNoMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		signal := NewWakeSignal()
		reads := 0
		ended := make(chan waitEnded, 1)
		go func() {
			err := signal.Until(ctx, func() bool {
				reads++
				return false
			})
			ended <- waitEnded{reads, err}
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case got := <-ended:
			if want := (waitEnded{1, context.Canceled}); got != want {
				t.Fatalf("the wait ended as %+v; want %+v", got, want)
			}
		default:
			t.Fatal("the wait still waits after its caller ended")
		}
	})
}
