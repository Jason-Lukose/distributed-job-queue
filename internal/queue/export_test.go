package queue

// ForgetFailure stands in for a retry in Next that failed as well.
func (c *Consumer) ForgetFailure() {
	for _, l := range c.lanes {
		l.behind = false
	}
}

// Buffered reports whether every listed lane has a message in memory.
func (c *Consumer) Buffered(priorities ...int16) bool {
	for i, l := range lanes {
		for _, p := range priorities {
			if l.priority == p && c.lanes[i].client.BufferedFetchRecords() == 0 {
				return false
			}
		}
	}
	return true
}
