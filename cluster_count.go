package gocb

import "sync"

type clusterCounter struct {
	lock  sync.Mutex
	open  uint
	limit uint
}

var openClusterCounter = &clusterCounter{
	limit: 1,
}

// SetMaxAllowedInstances sets how many Cluster objects can be open at once in this process
// before the SDK logs a warning about a possible resource leak. Defaults to 1.
func SetMaxAllowedInstances(n uint) {
	openClusterCounter.setLimit(n)
}

func (c *clusterCounter) setLimit(n uint) {
	c.lock.Lock()
	c.limit = n
	c.lock.Unlock()
}

func (c *clusterCounter) opened() {
	c.lock.Lock()
	c.open++
	open, limit := c.open, c.limit
	c.lock.Unlock()

	if open > limit {
		logWarnf("%d SDK Cluster objects are now open at once, above the warning limit of %d. "+
			"This may be a resource leak: reuse a single Cluster object, and close each one when it is no longer needed. "+
			"If this many is intended, raise the limit with gocb.SetMaxAllowedInstances.", open, limit)
	}
}

func (c *clusterCounter) closed() {
	c.lock.Lock()
	c.open--
	c.lock.Unlock()
}
