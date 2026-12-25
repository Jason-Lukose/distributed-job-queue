package queue

import (
	"slices"
	"testing"
)

func TestTurnsFollowShares(t *testing.T) {
	t.Parallel()
	var all []*lane
	for _, l := range lanes {
		all = append(all, &lane{topic: l.suffix, share: l.share})
	}
	high, low := all[0], all[2]
	turns := func(n int, open []*lane) map[*lane]int {
		got := map[*lane]int{}
		for range n {
			l := pick(open)
			pay(open, l)
			got[l]++
		}
		return got
	}
	for range 3 { // every ten turns, not only on average
		if got := turns(10, all); got[high] != 6 || got[all[1]] != 3 || got[low] != 1 {
			t.Errorf("ten turns: %d, %d, %d; want 6, 3, 1", got[high], got[all[1]], got[low])
		}
	}
	// An empty lane's turns go to the others, and it cannot save them up.
	turns(1000, []*lane{low})
	if got := turns(7, []*lane{high, low}); got[high] != 6 || got[low] != 1 {
		t.Errorf("seven turns without normal: %d high, %d low; want 6 and 1", got[high], got[low])
	}
	// Finding a lane empty costs it nothing: it is still next.
	for pick(all) != low {
		pay(all, pick(all))
	}
	turns(1, slices.DeleteFunc(slices.Clone(all), func(l *lane) bool { return l == low }))
	if pick(all) != low {
		t.Error("low lost its turn because it was empty for a moment")
	}
}
