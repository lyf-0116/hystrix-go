package hystrix

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"math/rand"
	"testing/quick"

	. "github.com/smartystreets/goconvey/convey"
)

func TestGetCircuit(t *testing.T) {
	defer Flush()

	Convey("when calling GetCircuit", t, func() {
		var created bool
		var err error
		_, created, err = GetCircuit("foo")

		Convey("once, the circuit should be created", func() {
			So(err, ShouldBeNil)
			So(created, ShouldEqual, true)
		})

		Convey("twice, the circuit should be reused", func() {
			_, created, err = GetCircuit("foo")
			So(err, ShouldBeNil)
			So(created, ShouldEqual, false)
		})
	})
}

func TestMultithreadedGetCircuit(t *testing.T) {
	defer Flush()

	Convey("calling GetCircuit", t, func() {
		numThreads := 100
		var numCreates int32
		var numRunningRoutines int32
		var startingLine sync.WaitGroup
		var finishLine sync.WaitGroup
		startingLine.Add(1)
		finishLine.Add(numThreads)

		for i := 0; i < numThreads; i++ {
			go func() {
				if atomic.AddInt32(&numRunningRoutines, 1) == int32(numThreads) {
					startingLine.Done()
				} else {
					startingLine.Wait()
				}

				_, created, _ := GetCircuit("foo")

				if created {
					atomic.AddInt32(&numCreates, 1)
				}

				finishLine.Done()
			}()
		}

		finishLine.Wait()

		Convey("should be threadsafe", func() {
			So(numCreates, ShouldEqual, int32(1))
		})
	})
}

func TestReportEventOpenThenClose(t *testing.T) {
	Convey("when a circuit is closed", t, func() {
		defer Flush()

		ConfigureCommand("", CommandConfig{ErrorPercentThreshold: 50})

		cb, _, err := GetCircuit("")
		So(err, ShouldEqual, nil)
		So(cb.IsOpen(), ShouldBeFalse)
		openedTime := cb.openedOrLastTestedTime

		Convey("but the metrics are unhealthy", func() {
			cb.metrics = metricFailingPercent(100)
			So(cb.metrics.IsHealthy(time.Now()), ShouldBeFalse)

			Convey("and a success is reported", func() {
				err = cb.ReportEvent([]string{"success"}, time.Now(), 0, cb.Generation())
				So(err, ShouldEqual, nil)

				Convey("the circuit does not open then close", func() {
					So(cb.openedOrLastTestedTime, ShouldEqual, openedTime)
				})
			})
		})
	})
}

func TestReportEventMultiThreaded(t *testing.T) {
	rand.Seed(time.Now().UnixNano())
	run := func() bool {
		defer Flush()
		// Make the circuit easily open and close intermittently.
		ConfigureCommand("", CommandConfig{
			MaxConcurrentRequests:  1,
			ErrorPercentThreshold:  1,
			RequestVolumeThreshold: 1,
			SleepWindow:            10,
		})
		cb, _, _ := GetCircuit("")
		count := 5
		wg := &sync.WaitGroup{}
		wg.Add(count)
		c := make(chan bool, count)
		for i := 0; i < count; i++ {
			go func() {
				defer func() {
					if r := recover(); r != nil {
						t.Error(r)
						c <- false
					} else {
						wg.Done()
					}
				}()
				// randomized eventType to open/close circuit
				eventType := "rejected"
				if rand.Intn(3) == 1 {
					eventType = "success"
				}
				err := cb.ReportEvent([]string{eventType}, time.Now(), time.Second, cb.Generation())
				if err != nil {
					t.Error(err)
				}
				time.Sleep(time.Millisecond)
				// cb.IsOpen() internally calls cb.setOpen()
				cb.IsOpen()
			}()
		}
		go func() {
			wg.Wait()
			c <- true
		}()
		return <-c
	}
	if err := quick.Check(run, nil); err != nil {
		t.Error(err)
	}
}

// flushMetrics waits until every event already sent to the metrics channel has
// been consumed by the monitoring goroutine.
func flushMetrics(cb *CircuitBreaker) {
	done := make(chan struct{})
	cb.metrics.Updates <- &commandExecution{Types: []string{}, flush: done}
	<-done
}

func TestStaleSuccessDoesNotCloseOpenCircuit(t *testing.T) {
	defer Flush()

	ConfigureCommand("stale", CommandConfig{
		RequestVolumeThreshold: 1,
		SleepWindow:            10,
	})

	cb, _, err := GetCircuit("stale")
	if err != nil {
		t.Fatal(err)
	}

	// A request admitted before the circuit opened carries the previous generation.
	staleGeneration := cb.Generation()
	cb.setOpen()
	if !cb.IsOpen() {
		t.Fatal("expected circuit to be open")
	}

	// A successful response from that in-flight request must not close the circuit.
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0, staleGeneration); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	if !cb.IsOpen() {
		t.Fatal("a stale success must not close the open circuit")
	}

	// The single in-window test runs under the current generation and is allowed
	// to close the circuit when it succeeds.
	time.Sleep(15 * time.Millisecond)
	allowed, testGeneration := cb.allowRequest()
	if !allowed {
		t.Fatal("expected the single test request to be allowed")
	}
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0, testGeneration); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	if cb.IsOpen() {
		t.Fatal("the in-window test success should close the circuit")
	}
}

func TestFailedTestRetripsAndInvalidatesPriorGeneration(t *testing.T) {
	defer Flush()

	ConfigureCommand("retrip", CommandConfig{
		RequestVolumeThreshold: 1,
		SleepWindow:            10,
	})

	cb, _, err := GetCircuit("retrip")
	if err != nil {
		t.Fatal(err)
	}

	cb.setOpen()
	firstGeneration := cb.Generation()

	time.Sleep(15 * time.Millisecond)
	allowed, testGeneration := cb.allowRequest()
	if !allowed {
		t.Fatal("expected the single test request to be allowed")
	}
	if testGeneration != firstGeneration {
		t.Fatalf("test generation %d, expected %d", testGeneration, firstGeneration)
	}

	// The test request fails: the circuit stays open, the slot is returned via a
	// fresh sleep window and the generation moves forward.
	if err := cb.ReportEvent([]string{"failure"}, time.Now(), 0, testGeneration); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	if !cb.IsOpen() {
		t.Fatal("a failed test should keep the circuit open")
	}
	if cb.Generation() != firstGeneration+1 {
		t.Fatalf("generation %d, expected %d", cb.Generation(), firstGeneration+1)
	}

	// A late success from the old test generation cannot close the circuit.
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0, firstGeneration); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	if !cb.IsOpen() {
		t.Fatal("a stale success from a previous generation must not close the circuit")
	}

	// A new test under the current generation can still close it.
	time.Sleep(15 * time.Millisecond)
	allowed, nextGeneration := cb.allowRequest()
	if !allowed {
		t.Fatal("expected the next test request to be allowed after the sleep window")
	}
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0, nextGeneration); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	if cb.IsOpen() {
		t.Fatal("the current-generation test success should close the circuit")
	}
}

func TestSingleTestPerSleepWindow(t *testing.T) {
	defer Flush()

	ConfigureCommand("single-test", CommandConfig{
		RequestVolumeThreshold: 1,
		SleepWindow:            50,
	})

	cb, _, err := GetCircuit("single-test")
	if err != nil {
		t.Fatal(err)
	}

	cb.setOpen()
	atomic.StoreInt64(&cb.openedOrLastTestedTime, time.Now().Add(-time.Second).UnixNano())

	first, _ := cb.allowRequest()
	second, _ := cb.allowRequest()
	if !first {
		t.Fatal("the first test request should be allowed")
	}
	if second {
		t.Fatal("only one test request may be allowed per sleep window")
	}

	// Failing the test hands the slot back immediately by starting a new window.
	if err := cb.ReportEvent([]string{"failure"}, time.Now(), 0, cb.Generation()); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)

	time.Sleep(60 * time.Millisecond)
	third, _ := cb.allowRequest()
	if !third {
		t.Fatal("a new test request should be allowed after the fresh sleep window")
	}
}

func TestCloseOnlyResetsCurrentEpisodeBuckets(t *testing.T) {
	defer Flush()

	ConfigureCommand("scoped-reset", CommandConfig{
		RequestVolumeThreshold: 1,
		SleepWindow:            10,
	})

	cb, _, err := GetCircuit("scoped-reset")
	if err != nil {
		t.Fatal(err)
	}

	// History from before the open episode must survive the close.
	if err := cb.ReportEvent([]string{"failure"}, time.Now(), 0, cb.Generation()); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	beforeOpenFailures := cb.metrics.DefaultCollector().Failures().Sum(time.Now())
	if beforeOpenFailures != 1 {
		t.Fatalf("pre-episode failures %v, expected 1", beforeOpenFailures)
	}

	// Rolling buckets are one second wide, so start the episode in a later
	// second than the pre-episode bucket to keep it outside the reset scope.
	time.Sleep(1100 * time.Millisecond)
	cb.setOpen()
	if err := cb.ReportEvent([]string{"short-circuit"}, time.Now(), 0, cb.Generation()); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)

	atomic.StoreInt64(&cb.openedOrLastTestedTime, time.Now().Add(-time.Second).UnixNano())
	allowed, generation := cb.allowRequest()
	if !allowed {
		t.Fatal("expected the single test request to be allowed")
	}
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0, generation); err != nil {
		t.Fatal(err)
	}
	flushMetrics(cb)
	// Read the state directly: the retained pre-episode failures can make
	// IsOpen() trip the circuit again on the next health check by design.
	if cb.open {
		t.Fatal("the test success should close the circuit")
	}

	// The episode's short-circuit bucket is gone, but the earlier failure remains.
	if got := cb.metrics.DefaultCollector().ShortCircuits().Sum(time.Now()); got != 0 {
		t.Fatalf("short-circuit buckets from the episode should be reset, got %v", got)
	}
	if got := cb.metrics.DefaultCollector().Failures().Sum(time.Now()); got != beforeOpenFailures {
		t.Fatalf("pre-episode failures should survive, got %v, expected %v", got, beforeOpenFailures)
	}
}

func TestIsOpenOpensOnlyOnce(t *testing.T) {
	defer Flush()

	ConfigureCommand("open-once", CommandConfig{
		RequestVolumeThreshold: 1,
		ErrorPercentThreshold:  1,
		SleepWindow:            10,
	})

	cb, _, err := GetCircuit("open-once")
	if err != nil {
		t.Fatal(err)
	}
	cb.metrics = metricFailingPercent(100)

	if !cb.IsOpen() {
		t.Fatal("expected the unhealthy circuit to open")
	}
	generation := cb.Generation()

	// Every additional read must observe the same episode instead of re-opening it.
	if !cb.IsOpen() || !cb.IsOpen() {
		t.Fatal("expected the circuit to stay open")
	}
	if cb.Generation() != generation {
		t.Fatalf("generation changed on a read: %d, expected %d", cb.Generation(), generation)
	}
}
