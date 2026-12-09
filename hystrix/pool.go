package hystrix

import "sync"

// poolTicketBuffer is the backing capacity of the ticket channel. It is sized
// generously so that shrinking MaxConcurrentRequests at runtime can never block
// a Return while old tickets come back; the effective concurrency limit is
// enforced in AcquireTicket against the live configuration, not by the buffer.
const poolTicketBuffer = 4096

type executorPool struct {
	Name    string
	Metrics *poolMetrics

	mu     sync.Mutex
	active int

	Tickets chan *struct{}
}

func newExecutorPool(name string) *executorPool {
	p := &executorPool{}
	p.Name = name
	p.Metrics = newPoolMetrics(name)

	p.Tickets = make(chan *struct{}, poolTicketBuffer)
	for i := 0; i < poolTicketBuffer; i++ {
		p.Tickets <- &struct{}{}
	}

	return p
}

// Max returns the currently configured concurrency limit. Configuration
// changes take effect immediately rather than being frozen at pool creation.
func (p *executorPool) Max() int {
	return getSettings(p.Name).MaxConcurrentRequests
}

// AcquireTicket reserves one slot against the live MaxConcurrentRequests
// setting. It returns false when the configured limit is already reached.
func (p *executorPool) AcquireTicket() (*struct{}, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.Max() <= 0 || p.active >= p.Max() {
		return nil, false
	}

	ticket := <-p.Tickets
	p.active++
	return ticket, true
}

func (p *executorPool) Return(ticket *struct{}) {
	if ticket == nil {
		return
	}

	p.mu.Lock()
	active := p.active
	if p.active > 0 {
		p.active--
	}
	p.mu.Unlock()

	p.Metrics.Updates <- poolMetricsUpdate{
		activeCount: active,
	}
	p.Tickets <- ticket
}

func (p *executorPool) ActiveCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active
}
