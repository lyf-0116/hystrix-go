package rolling

import (
	"testing"
	"time"

	. "github.com/smartystreets/goconvey/convey"
)

func TestMax(t *testing.T) {

	Convey("when adding values to a rolling number", t, func() {
		n := NewNumber()
		for _, x := range []float64{10, 11, 9} {
			n.UpdateMax(x)
			time.Sleep(1 * time.Second)
		}

		Convey("it should know the maximum", func() {
			So(n.Max(time.Now()), ShouldEqual, 11)
		})
	})
}

func TestAvg(t *testing.T) {
	Convey("when adding values to a rolling number", t, func() {
		n := NewNumber()
		for _, x := range []float64{0.5, 1.5, 2.5, 3.5, 4.5} {
			n.Increment(x)
			time.Sleep(1 * time.Second)
		}

		Convey("it should divide the window sum by the buckets actually present", func() {
			So(n.Avg(time.Now()), ShouldEqual, 2.5)
		})
	})
}

func TestAvgEmpty(t *testing.T) {
	Convey("when no values have been recorded", t, func() {
		n := NewNumber()

		Convey("the average should be zero without dividing by a fixed window size", func() {
			So(n.Avg(time.Now()), ShouldEqual, 0)
		})
	})
}

func TestRollingWindowBoundaries(t *testing.T) {
	Convey("given a value recorded in each of several one-second buckets", t, func() {
		n := NewNumber()
		now := time.Now()
		for age := int64(0); age <= windowSeconds; age++ {
			ts := now.Unix() - age
			n.Mutex.Lock()
			n.Buckets[ts] = &numberBucket{Value: 1}
			n.Mutex.Unlock()
		}

		Convey("Sum only includes buckets strictly inside the last windowSeconds", func() {
			So(n.Sum(now), ShouldEqual, windowSeconds)
		})

		Convey("write-side purge removes the same buckets that reads exclude", func() {
			n.removeOldBuckets()
			n.Mutex.RLock()
			_, hasEdge := n.Buckets[now.Unix()-windowSeconds]
			n.Mutex.RUnlock()
			So(hasEdge, ShouldBeFalse)
			So(n.Sum(now), ShouldEqual, windowSeconds)
		})
	})
}

func BenchmarkRollingNumberIncrement(b *testing.B) {
	n := NewNumber()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		n.Increment(1)
	}
}

func BenchmarkRollingNumberUpdateMax(b *testing.B) {
	n := NewNumber()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		n.UpdateMax(float64(i))
	}
}
