package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testkafka"
)

// fill sends n messages of one priority and returns their job IDs. IDs of
// different priorities do not overlap.
func fill(t *testing.T, cfg queue.Config, priority int16, n int) map[string]int16 {
	t.Helper()
	ids := make([]string, n)
	owner := map[string]int16{}
	for i := range ids {
		ids[i] = jobID(int(priority)*1_000_000 + i)
		owner[ids[i]] = priority
	}
	sendWith(t, cfg, priority, ids...)
	return owner
}

// arrive waits until a message of every listed priority is in memory, so that
// a test does not depend on which topic Kafka answers first.
func arrive(t *testing.T, c *queue.Consumer, priorities ...int16) {
	t.Helper()
	ctx := testContext(t)
	for !c.Buffered(priorities...) {
		if ctx.Err() != nil {
			t.Fatal("messages did not arrive")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func take(t *testing.T, c *queue.Consumer, limit int, owner ...map[string]int16) map[int16]int {
	t.Helper()
	ctx := testContext(t)
	batch := c.Next(ctx, limit)
	got := map[int16]int{}
	for _, id := range batch.JobIDs {
		for _, o := range owner {
			if p, ok := o[id]; ok {
				got[p]++
			}
		}
	}
	if err := batch.Done(ctx); err != nil {
		t.Fatal(err)
	}
	return got
}

// TestTurnsFollowShares checks the exact numbers. Here a topic can look empty
// for a moment between two fetches, so allow some slack.
func TestSharesHoldUnderBacklog(t *testing.T) {
	t.Parallel()
	cfg := testkafka.WithTopic(t)
	high, normal, low := fill(t, cfg, queue.High, 300), fill(t, cfg, queue.Normal, 300), fill(t, cfg, queue.Low, 300)
	c := consumer(t, cfg)
	total := map[int16]int{}
	for range 100 { // a busy worker usually asks for one
		arrive(t, c, queue.High, queue.Normal, queue.Low)
		for p, n := range take(t, c, 1, high, normal, low) {
			total[p] += n
		}
	}
	if h, n, l := total[queue.High], total[queue.Normal], total[queue.Low]; h < 55 || h > 65 || n < 25 || n > 35 || l < 7 || l > 13 {
		t.Errorf("100 messages: high %d, normal %d, low %d; want about 60, 30, and 10", h, n, l)
	}
}

func TestEmptyTopicGivesUpItsTurn(t *testing.T) {
	t.Parallel()
	cfg := testkafka.WithTopic(t)
	low := fill(t, cfg, queue.Low, 50)
	c := consumer(t, cfg)
	arrive(t, c, queue.Low)
	if got := take(t, c, 1, low); got[queue.Low] != 1 {
		t.Error("nothing was taken while only low messages wait")
	}
}

func TestLowIsNotStarved(t *testing.T) {
	t.Parallel()
	cfg := testkafka.WithTopic(t)
	low := fill(t, cfg, queue.Low, 3)
	high := fill(t, cfg, queue.High, 200)
	c := consumer(t, cfg)
	arrive(t, c, queue.High, queue.Low)
	got := 0
	for range 60 { // with normal empty, low gets one turn in seven
		got += take(t, c, 1, high, low)[queue.Low]
	}
	if got != 3 {
		t.Errorf("received %d of 3 low messages while 200 high ones waited", got)
	}
}

func TestIdleConsumerStopsAtOnce(t *testing.T) {
	t.Parallel()
	c := consumer(t, testkafka.WithTopic(t))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	if got := c.Next(ctx, 8); len(got.JobIDs) != 0 {
		t.Errorf("got %v", got.JobIDs)
	}
	if d := time.Since(started); d < 150*time.Millisecond || d > 3*time.Second {
		t.Errorf("returned after %s, want about 200ms", d)
	}
}
