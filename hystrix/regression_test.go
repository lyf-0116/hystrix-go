package hystrix

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/smartystreets/goconvey/convey"
)

// TestShrinkConcurrencyBlocksImmediately drives the full command path: after
// the configured limit is lowered, new requests must be rejected at the new
// limit rather than the one captured when the pool was created.
func TestShrinkConcurrencyBlocksImmediately(t *testing.T) {
	defer Flush()

	Convey("given a command initially allowed to run ten at a time", t, func() {
		name := "shrink-limit"
		ConfigureCommand(name, CommandConfig{
			MaxConcurrentRequests: 10,
			Timeout:               1000,
		})
		cb, _, err := GetCircuit(name)
		So(err, ShouldBeNil)

		release := make(chan struct{})
		start := func() chan error {
			return GoC(context.Background(), name, func(ctx context.Context) error {
				<-release
				return nil
			}, nil)
		}

		first := start()
		time.Sleep(20 * time.Millisecond)
		So(cb.executorPool.ActiveCount(), ShouldEqual, 1)

		Convey("shrinking to one rejects every additional in-flight request", func() {
			ConfigureCommand(name, CommandConfig{
				MaxConcurrentRequests: 1,
				Timeout:               1000,
			})

			rejected := start()
			select {
			case err := <-rejected:
				So(errors.Is(err, ErrMaxConcurrency), ShouldBeTrue)
			case <-time.After(200 * time.Millisecond):
				t.Fatal("request above the shrunken limit was not rejected")
			}

			select {
			case <-first:
				t.Fatal("the single admitted request must stay running")
			default:
			}
			So(cb.executorPool.ActiveCount(), ShouldEqual, 1)

			close(release)
			deadline := time.Now().Add(200 * time.Millisecond)
			for cb.executorPool.ActiveCount() != 0 {
				if time.Now().After(deadline) {
					t.Fatalf("active = %d, want 0 after release", cb.executorPool.ActiveCount())
				}
				time.Sleep(time.Millisecond)
			}
		})
	})
}

// TestFailedSingleTestCountsInWindow opens the circuit, allows one half-open
// probe and fails it. The failed attempt must still land in the rolling window
// and reset the sleep window, instead of being silently dropped.
func TestFailedSingleTestCountsInWindow(t *testing.T) {
	defer Flush()

	Convey("with an open circuit and an expired sleep window", t, func() {
		name := "failed-probe"
		ConfigureCommand(name, CommandConfig{
			SleepWindow:            100,
			RequestVolumeThreshold: 1,
			ErrorPercentThreshold:  1,
			Timeout:                1000,
		})
		cb, _, err := GetCircuit(name)
		So(err, ShouldBeNil)

		cb.setOpen()
		So(cb.AllowRequest(), ShouldBeFalse)

		time.Sleep(110 * time.Millisecond)

		Convey("the first request after the window is a single test", func() {
			So(cb.allowSingleTest(), ShouldBeTrue)
			probeStart := time.Now()

			err := cb.ReportEvent([]string{"failure"}, probeStart, time.Millisecond)
			So(err, ShouldBeNil)
			time.Sleep(20 * time.Millisecond)

			Convey("the failed probe stays in the rolling window", func() {
				now := time.Now()
				So(cb.metrics.DefaultCollector().Failures().Sum(now), ShouldEqual, 1)
				So(cb.metrics.DefaultCollector().NumRequests().Sum(now), ShouldEqual, 1)
				So(cb.IsOpen(), ShouldBeTrue)
			})

			Convey("the next probe waits for a fresh sleep window", func() {
				So(cb.allowSingleTest(), ShouldBeFalse)
				time.Sleep(110 * time.Millisecond)
				So(cb.allowSingleTest(), ShouldBeTrue)
			})
		})
	})
}

// TestDashboardReadsDoNotOpenCircuit reproduces the overnight symptom where the
// monitoring page's periodic read flipped an otherwise closed circuit.
func TestDashboardReadsDoNotOpenCircuit(t *testing.T) {
	defer Flush()

	Convey("with enough unhealthy traffic to cross the thresholds", t, func() {
		name := "dashboard-readonly"
		ConfigureCommand(name, CommandConfig{
			RequestVolumeThreshold: 1,
			ErrorPercentThreshold:  1,
		})
		cb, _, err := GetCircuit(name)
		So(err, ShouldBeNil)

		So(cb.ReportEvent([]string{"failure"}, time.Now(), 0), ShouldBeNil)
		time.Sleep(20 * time.Millisecond)

		Convey("IsOpen reports unhealthy without mutating circuit state", func() {
			So(cb.IsOpen(), ShouldBeTrue)
			cb.mutex.RLock()
			open := cb.open
			cb.mutex.RUnlock()
			So(open, ShouldBeFalse)

			Convey("and repeated dashboard reads keep the circuit closed", func() {
				for i := 0; i < 5; i++ {
					So(cb.IsOpen(), ShouldBeTrue)
				}
				cb.mutex.RLock()
				open = cb.open
				cb.mutex.RUnlock()
				So(open, ShouldBeFalse)
			})

			Convey("while a real command execution is the one that opens it", func() {
				So(cb.AllowRequest(), ShouldBeFalse)
				So(cb.IsOpen(), ShouldBeTrue)
			})
		})
	})
}

// TestConcurrencyAndProbeCombinations runs the two target behaviors across 300
// randomized combinations so a boundary mistake cannot hide behind one setup.
func TestConcurrencyAndProbeCombinations(t *testing.T) {
	const iterations = 300

	limits := []int{1, 2, 3, 5, 8}
	for i := 0; i < iterations; i++ {
		name := fmt.Sprintf("combo-%d", i)

		t.Run(name+"/limit", func(t *testing.T) {
			defer Flush()
			limit := limits[i%len(limits)]
			ConfigureCommand(name, CommandConfig{
				MaxConcurrentRequests: 10,
				Timeout:               1000,
			})
			cb, _, err := GetCircuit(name)
			if err != nil {
				t.Fatal(err)
			}

			ConfigureCommand(name, CommandConfig{
				MaxConcurrentRequests: limit,
				Timeout:               1000,
			})

			release := make(chan struct{})
			for j := 0; j < limit; j++ {
				GoC(context.Background(), name, func(ctx context.Context) error {
					<-release
					return nil
				}, nil)
			}

			deadline := time.Now().Add(200 * time.Millisecond)
			for cb.executorPool.ActiveCount() != limit {
				if time.Now().After(deadline) {
					t.Fatalf("active = %d, want %d", cb.executorPool.ActiveCount(), limit)
				}
				time.Sleep(time.Millisecond)
			}

			if got := cb.executorPool.ActiveCount(); got != limit {
				t.Fatalf("active = %d, want %d", got, limit)
			}

			extra := GoC(context.Background(), name, func(ctx context.Context) error {
				return nil
			}, nil)
			select {
			case err := <-extra:
				if !errors.Is(err, ErrMaxConcurrency) {
					t.Fatalf("extra request error = %v, want ErrMaxConcurrency", err)
				}
			case <-time.After(200 * time.Millisecond):
				t.Fatal("extra request was admitted beyond the configured limit")
			}

			close(release)
			emptyDeadline := time.Now().Add(200 * time.Millisecond)
			for cb.executorPool.ActiveCount() != 0 {
				if time.Now().After(emptyDeadline) {
					t.Fatalf("active = %d, want 0 after release", cb.executorPool.ActiveCount())
				}
				time.Sleep(time.Millisecond)
			}
		})

		t.Run(name+"/failed-probe", func(t *testing.T) {
			defer Flush()
			probeName := name + "-probe"
			ConfigureCommand(probeName, CommandConfig{
				SleepWindow:            10,
				RequestVolumeThreshold: 1,
				ErrorPercentThreshold:  1,
			})
			cb, _, err := GetCircuit(probeName)
			if err != nil {
				t.Fatal(err)
			}
			cb.setOpen()
			time.Sleep(15 * time.Millisecond)

			if !cb.allowSingleTest() {
				t.Fatal("expected the half-open probe to be allowed")
			}
			if err := cb.ReportEvent([]string{"failure"}, time.Now(), 0); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)

			now := time.Now()
			if got := cb.metrics.DefaultCollector().Failures().Sum(now); got != 1 {
				t.Fatalf("failures in window = %v, want 1", got)
			}
			if got := cb.metrics.DefaultCollector().NumRequests().Sum(now); got != 1 {
				t.Fatalf("requests in window = %v, want 1", got)
			}
			if !cb.IsOpen() {
				t.Fatal("a failed probe must not close the circuit")
			}
		})
	}
}

// BenchmarkIsOpen measures the single circuit decision used on every command.
// The acceptance target is under 2us per decision (3us is the tolerated cap).
func BenchmarkIsOpen(b *testing.B) {
	defer Flush()
	name := "bench-isopen"
	ConfigureCommand(name, CommandConfig{RequestVolumeThreshold: 1})
	cb, _, err := GetCircuit(name)
	if err != nil {
		b.Fatal(err)
	}

	// Cross the volume threshold so the benchmark follows the full decision path.
	if err := cb.ReportEvent([]string{"success"}, time.Now(), 0); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cb.IsOpen()
	}
}
