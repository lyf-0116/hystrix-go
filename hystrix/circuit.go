package hystrix

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// CircuitBreaker is created for each ExecutorPool to track whether requests
// should be attempted, or rejected if the Health of the circuit is too low.
type CircuitBreaker struct {
	Name                   string
	open                   bool
	forceOpen              bool
	mutex                  *sync.RWMutex
	openedOrLastTestedTime int64
	// generation identifies the current open episode of the circuit. It is
	// bumped every time the circuit opens (or re-opens after a failed test) so
	// that requests admitted before the episode started can never close it.
	generation uint64
	// episodeStartedAt is the moment the current open episode began. It scopes
	// the metric reset performed when the circuit closes again.
	episodeStartedAt int64

	executorPool *executorPool
	metrics      *metricExchange
}

var (
	circuitBreakersMutex *sync.RWMutex
	circuitBreakers      map[string]*CircuitBreaker
)

func init() {
	circuitBreakersMutex = &sync.RWMutex{}
	circuitBreakers = make(map[string]*CircuitBreaker)
}

// GetCircuit returns the circuit for the given command and whether this call created it.
func GetCircuit(name string) (*CircuitBreaker, bool, error) {
	circuitBreakersMutex.RLock()
	_, ok := circuitBreakers[name]
	if !ok {
		circuitBreakersMutex.RUnlock()
		circuitBreakersMutex.Lock()
		defer circuitBreakersMutex.Unlock()
		// because we released the rlock before we obtained the exclusive lock,
		// we need to double check that some other thread didn't beat us to
		// creation.
		if cb, ok := circuitBreakers[name]; ok {
			return cb, false, nil
		}
		circuitBreakers[name] = newCircuitBreaker(name)
	} else {
		defer circuitBreakersMutex.RUnlock()
	}

	return circuitBreakers[name], !ok, nil
}

// Flush purges all circuit and metric information from memory.
func Flush() {
	circuitBreakersMutex.Lock()
	defer circuitBreakersMutex.Unlock()

	for name, cb := range circuitBreakers {
		cb.metrics.Reset()
		cb.executorPool.Metrics.Reset()
		delete(circuitBreakers, name)
	}
}

// newCircuitBreaker creates a CircuitBreaker with associated Health
func newCircuitBreaker(name string) *CircuitBreaker {
	c := &CircuitBreaker{}
	c.Name = name
	c.executorPool = newExecutorPool(name)
	c.mutex = &sync.RWMutex{}
	c.metrics = newMetricExchange(name, c)

	return c
}

// toggleForceOpen allows manually causing the fallback logic for all instances
// of a given command.
func (circuit *CircuitBreaker) toggleForceOpen(toggle bool) error {
	circuit, _, err := GetCircuit(circuit.Name)
	if err != nil {
		return err
	}

	circuit.forceOpen = toggle
	return nil
}

// IsOpen is called before any Command execution to check whether or
// not it should be attempted. An "open" circuit means it is disabled.
func (circuit *CircuitBreaker) IsOpen() bool {
	circuit.mutex.RLock()
	o := circuit.forceOpen || circuit.open
	circuit.mutex.RUnlock()

	if o {
		return true
	}

	if uint64(circuit.metrics.Requests().Sum(time.Now())) < getSettings(circuit.Name).RequestVolumeThreshold {
		return false
	}

	if !circuit.metrics.IsHealthy(time.Now()) {
		// too many failures, open the circuit. setOpen takes the write lock and
		// re-checks the state, so calling it from this read path is idempotent
		// instead of mutating the circuit on every IsOpen call.
		circuit.setOpen()
		return true
	}

	return false
}

// AllowRequest is checked before a command executes, ensuring that circuit state and metric health allow it.
// When the circuit is open, this call will occasionally return true to measure whether the external service
// has recovered.
func (circuit *CircuitBreaker) AllowRequest() bool {
	allowed, _ := circuit.allowRequest()
	return allowed
}

// allowRequest mirrors AllowRequest but also returns the generation the
// admitted request belongs to. The generation travels with the request and is
// reported back through the metrics channel when it finishes.
func (circuit *CircuitBreaker) allowRequest() (bool, uint64) {
	if !circuit.IsOpen() {
		return true, circuit.Generation()
	}

	return circuit.allowSingleTest()
}

// Generation returns the generation of the circuit's current open episode.
func (circuit *CircuitBreaker) Generation() uint64 {
	return atomic.LoadUint64(&circuit.generation)
}

func (circuit *CircuitBreaker) allowSingleTest() (bool, uint64) {
	circuit.mutex.Lock()
	defer circuit.mutex.Unlock()

	if !circuit.open {
		return false, circuit.generation
	}

	now := time.Now().UnixNano()
	if now <= atomic.LoadInt64(&circuit.openedOrLastTestedTime)+getSettings(circuit.Name).SleepWindow.Nanoseconds() {
		return false, circuit.generation
	}

	// Only one request may claim the test slot per sleep window. Advancing the
	// timestamp under the write lock both reserves the slot and keeps its
	// semantics identical to the timestamp written by setOpen/retrip.
	atomic.StoreInt64(&circuit.openedOrLastTestedTime, now)
	log.Printf("hystrix-go: allowing single test to possibly close circuit %v", circuit.Name)

	return true, circuit.generation
}

func (circuit *CircuitBreaker) setOpen() {
	circuit.mutex.Lock()
	defer circuit.mutex.Unlock()

	if circuit.open {
		return
	}

	log.Printf("hystrix-go: opening circuit %v", circuit.Name)

	now := time.Now().UnixNano()
	atomic.StoreInt64(&circuit.openedOrLastTestedTime, now)
	atomic.StoreInt64(&circuit.episodeStartedAt, now)
	atomic.AddUint64(&circuit.generation, 1)
	circuit.open = true
}

// retrip re-opens the circuit after the single in-window test fails. The test
// slot is handed back by starting a fresh sleep window, and the generation is
// bumped so that requests admitted during the previous episode can no longer
// close the circuit when they eventually finish.
func (circuit *CircuitBreaker) retrip() {
	circuit.mutex.Lock()
	defer circuit.mutex.Unlock()

	if !circuit.open {
		return
	}

	log.Printf("hystrix-go: re-opening circuit %v after failed test", circuit.Name)

	now := time.Now().UnixNano()
	atomic.StoreInt64(&circuit.openedOrLastTestedTime, now)
	atomic.StoreInt64(&circuit.episodeStartedAt, now)
	atomic.AddUint64(&circuit.generation, 1)
}

func (circuit *CircuitBreaker) setClose() {
	circuit.mutex.Lock()
	defer circuit.mutex.Unlock()

	if !circuit.open {
		return
	}

	log.Printf("hystrix-go: closing circuit %v", circuit.Name)

	circuit.open = false
	// Only clear the buckets belonging to the open episode that just ended.
	// Failure history recorded before the episode stays on the rolling window
	// for the dashboard instead of being wiped wholesale.
	circuit.metrics.ResetSince(time.Unix(0, atomic.LoadInt64(&circuit.episodeStartedAt)))
}

// ReportEvent records command metrics for tracking recent error rates and exposing data to the dashboard.
func (circuit *CircuitBreaker) ReportEvent(eventTypes []string, start time.Time, runDuration time.Duration, generation uint64) error {
	if len(eventTypes) == 0 {
		return fmt.Errorf("no event types sent for metrics")
	}

	var concurrencyInUse float64
	if circuit.executorPool.Max > 0 {
		concurrencyInUse = float64(circuit.executorPool.ActiveCount()) / float64(circuit.executorPool.Max)
	}

	select {
	case circuit.metrics.Updates <- &commandExecution{
		Types:            eventTypes,
		Start:            start,
		RunDuration:      runDuration,
		ConcurrencyInUse: concurrencyInUse,
		Generation:       generation,
	}:
	default:
		return CircuitError{Message: fmt.Sprintf("metrics channel (%v) is at capacity", circuit.Name)}
	}

	return nil
}

// applyExecution consumes a single reported event on the metrics goroutine.
// Because the metrics channel is FIFO and this is its only consumer, the
// ordering between a state transition and the metric reset that follows it no
// longer depends on the order of the original ReportEvent calls.
func (circuit *CircuitBreaker) applyExecution(update *commandExecution) {
	// Events produced by requests that never reached the downstream do not
	// describe the health of a test request.
	switch update.Types[0] {
	case "short-circuit", "rejected":
		return
	}

	circuit.mutex.RLock()
	open := circuit.open
	generation := circuit.generation
	circuit.mutex.RUnlock()

	if !open || update.Generation != generation {
		// A stale success comes from a request admitted before this open
		// episode and must not close the circuit.
		return
	}

	if update.Types[0] == "success" {
		circuit.setClose()
	} else {
		circuit.retrip()
	}
}
