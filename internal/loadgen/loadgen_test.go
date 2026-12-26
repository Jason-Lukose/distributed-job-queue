package loadgen

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// The server accepts one call at a time and hangs once for a second. All calls
// that were due meanwhile were slow for their callers, and must count as slow.
func TestSlowServerDoesNotSlowTheSchedule(t *testing.T) {
	t.Parallel()
	const stall = time.Second
	var server sync.Mutex
	samples := Run(context.Background(), 200, 3*time.Second, func(_ context.Context, i int) (int, error) {
		server.Lock()
		defer server.Unlock()
		if i == 200 {
			time.Sleep(stall)
		}
		return 1, nil
	})
	if len(samples) != 600 {
		t.Fatalf("%d calls, want 600", len(samples))
	}
	if d := samples[599].Due; d != 2995*time.Millisecond {
		t.Errorf("the last call was due at %s", d)
	}
	if late := Percentile(samples, 100, Late); late > stall/2 {
		t.Errorf("a call was made %s late: the generator waited for the server", late)
	}
	slow := 0
	for _, s := range samples {
		if s.Took > stall/2 {
			slow++
		}
	}
	// Those due in the first half of the stall waited for more than the rest.
	if slow < 80 || slow > 160 {
		t.Errorf("%d slow calls, want about 100", slow)
	}
	if p := Percentile(samples, 99, Took); p < stall*9/10 {
		t.Errorf("p99 is %s and hides a stall of %s", p, stall)
	}
}

func TestSamplesKeepTriesAndErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	samples := Run(context.Background(), 1000, 10*time.Millisecond, func(_ context.Context, i int) (int, error) {
		if i == 3 {
			return 4, boom
		}
		return 1, nil
	})
	for i, s := range samples {
		if failed := i == 3; errors.Is(s.Err, boom) != failed || (s.Tries == 4) != failed {
			t.Errorf("call %d: %+v", i, s)
		}
	}
}

func TestPercentile(t *testing.T) {
	t.Parallel()
	var samples []Sample
	for i := 100; i >= 1; i-- {
		samples = append(samples, Sample{Took: time.Duration(i)})
	}
	for p, want := range map[float64]time.Duration{50: 50, 99: 99, 100: 100} {
		if got := Percentile(samples, p, Took); got != want {
			t.Errorf("p%v = %d, want %d", p, got, want)
		}
	}
	if got := Percentile(samples[:10], 99, Took); got != 100 {
		t.Errorf("p99 of ten samples = %d, want the largest", got)
	}
	if got := Percentile(nil, 99, Took); got != 0 {
		t.Errorf("p99 of nothing = %d", got)
	}
}
