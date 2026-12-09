package hystrix

import (
	"testing"
	"time"

	. "github.com/smartystreets/goconvey/convey"
)

func TestReturn(t *testing.T) {
	defer Flush()

	Convey("when returning a ticket to the pool", t, func() {
		ConfigureCommand("pool", CommandConfig{MaxConcurrentRequests: 2})
		pool := newExecutorPool("pool")
		ticket, ok := pool.AcquireTicket()
		So(ok, ShouldBeTrue)
		pool.Return(ticket)
		time.Sleep(1 * time.Millisecond)
		Convey("total executed requests should increment", func() {
			So(pool.Metrics.Executed.Sum(time.Now()), ShouldEqual, 1)
		})
	})
}

func TestActiveCount(t *testing.T) {
	defer Flush()

	Convey("when 3 tickets are pulled", t, func() {
		ConfigureCommand("pool", CommandConfig{MaxConcurrentRequests: 3})
		pool := newExecutorPool("pool")
		_, ok := pool.AcquireTicket()
		So(ok, ShouldBeTrue)
		_, ok = pool.AcquireTicket()
		So(ok, ShouldBeTrue)
		ticket, ok := pool.AcquireTicket()
		So(ok, ShouldBeTrue)

		Convey("ActiveCount() should be 3", func() {
			So(pool.ActiveCount(), ShouldEqual, 3)
		})

		Convey("and one is returned", func() {
			pool.Return(ticket)

			Convey("max active requests should be 3", func() {
				time.Sleep(1 * time.Millisecond) // allow poolMetrics to process channel
				So(pool.Metrics.MaxActiveRequests.Max(time.Now()), ShouldEqual, 3)
			})
		})
	})
}

func TestDynamicConcurrencyLimit(t *testing.T) {
	defer Flush()

	Convey("given a pool created with the default concurrency limit", t, func() {
		ConfigureCommand("dynamic", CommandConfig{MaxConcurrentRequests: 10})
		pool := newExecutorPool("dynamic")

		Convey("shrinking the limit blocks new requests immediately", func() {
			ConfigureCommand("dynamic", CommandConfig{MaxConcurrentRequests: 1})

			ticket, ok := pool.AcquireTicket()
			So(ok, ShouldBeTrue)
			So(pool.ActiveCount(), ShouldEqual, 1)

			_, ok = pool.AcquireTicket()
			So(ok, ShouldBeFalse)
			So(pool.Max(), ShouldEqual, 1)

			Convey("and growing it again admits requests once slots free up", func() {
				ConfigureCommand("dynamic", CommandConfig{MaxConcurrentRequests: 2})
				second, ok := pool.AcquireTicket()
				So(ok, ShouldBeTrue)
				So(pool.ActiveCount(), ShouldEqual, 2)

				_, ok = pool.AcquireTicket()
				So(ok, ShouldBeFalse)

				pool.Return(ticket)
				pool.Return(second)
				time.Sleep(time.Millisecond)
				So(pool.ActiveCount(), ShouldEqual, 0)
			})
		})
	})
}
