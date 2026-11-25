package fault

import (
	"fmt"
	"sync"
)

type Controller struct {
	mu    sync.Mutex
	armed map[string]int
}

func New() *Controller { return &Controller{armed: map[string]int{}} }
func (c *Controller) Arm(point string, hits int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.armed[point] = hits
}
func (c *Controller) Clear() { c.mu.Lock(); defer c.mu.Unlock(); c.armed = map[string]int{} }
func (c *Controller) Check(point string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.armed[point]
	if n <= 0 {
		return nil
	}
	n--
	c.armed[point] = n
	if n == 0 {
		return fmt.Errorf("injected fault at %s", point)
	}
	return nil
}
