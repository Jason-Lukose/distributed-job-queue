package queue

// ForgetFailure stands in for a retry in Next that failed as well.
func (c *Consumer) ForgetFailure() { c.behind = false }
