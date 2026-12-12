package tail

import (
	"testing"

	"github.com/jackc/pglogrepl"
)

type item pglogrepl.LSN

func (i item) Commit() pglogrepl.LSN { return pglogrepl.LSN(i) }

// Size makes each item take a tenth of its position, in bytes.
func (i item) Size() int64 { return int64(i) / 10 }

// unbounded is a bound of bytes no test reaches.
const unbounded = 1 << 62

func TestSinceKeepsTheLatest(t *testing.T) {
	tl := New[item](3, unbounded)
	if _, ok := tl.Newest(); ok {
		t.Fatal("empty tail has a newest item")
	}
	for _, l := range []item{10, 20, 30, 40} {
		tl.Append(l)
	}
	if got, _ := tl.Newest(); got != 40 {
		t.Fatalf("newest %v, want 40", got)
	}
	got, ok := tl.Since(10)
	if !ok || len(got) != 3 || got[0] != 20 || got[2] != 40 {
		t.Fatalf("Since(10) = %v %v", got, ok)
	}
	got, ok = tl.Since(30)
	if !ok || len(got) != 1 || got[0] != 40 {
		t.Fatalf("Since(30) = %v %v", got, ok)
	}
	if got, ok = tl.Since(40); !ok || len(got) != 0 {
		t.Fatalf("Since(40) = %v %v", got, ok)
	}
}

func TestSinceReportsDroppedItems(t *testing.T) {
	tl := New[item](2, unbounded)
	for _, l := range []item{10, 20, 30} {
		tl.Append(l)
	}
	if _, ok := tl.Since(5); ok {
		t.Fatal("Since(5) is ok though 10 was dropped")
	}
}

func TestRaiseRefusesWhatCameBefore(t *testing.T) {
	tl := New[item](5, unbounded)
	tl.Raise(100)
	if _, ok := tl.Since(99); ok {
		t.Fatal("Since(99) is ok below the floor")
	}
	tl.Append(110)
	if got, ok := tl.Since(100); !ok || len(got) != 1 {
		t.Fatalf("Since(100) = %v %v", got, ok)
	}
	tl.Raise(50)
	if _, ok := tl.Since(100); !ok {
		t.Fatal("Raise lowered the floor")
	}
}

func TestThroughStopsBeforeTheFirstItemSawDoesNotHoldFor(t *testing.T) {
	tl := New[item](5, unbounded)
	tl.Raise(100)
	for _, l := range []item{110, 120, 130} {
		tl.Append(l)
	}
	for last, want := range map[item]pglogrepl.LSN{100: 100, 120: 120, 130: 130} {
		if got := tl.Through(func(i item) bool { return i <= last }); got != want {
			t.Errorf("through %v: got %v, want %v", last, got, want)
		}
	}
}

func TestThroughStaysAtOrAboveARaisedFloor(t *testing.T) {
	tl := New[item](5, unbounded)
	tl.Append(110)
	tl.Append(120)
	// A stream that resumes past them raises the floor and keeps them.
	tl.Raise(200)
	all := func(item) bool { return true }
	if got := tl.Through(all); got != 200 {
		t.Fatalf("got %v, want the floor", got)
	}
	tl.Append(210)
	if got := tl.Through(all); got != 210 {
		t.Fatalf("got %v, want the newest", got)
	}
	if _, ok := tl.Since(tl.Through(all)); !ok {
		t.Fatal("Since refused what Through returned")
	}
}

func TestChangedClosesOnAppend(t *testing.T) {
	tl := New[item](1, unbounded)
	ch := tl.Changed()
	select {
	case <-ch:
		t.Fatal("closed before any append")
	default:
	}
	tl.Append(1)
	<-ch
}

func TestResetDropsEverythingAndWakesWaiters(t *testing.T) {
	tl := New[item](5, unbounded)
	tl.Append(10)
	tl.Append(20)
	changed := tl.Changed()
	tl.Reset(100)
	select {
	case <-changed:
	default:
		t.Fatal("Reset did not wake a waiter")
	}
	if _, ok := tl.Since(20); ok {
		t.Fatal("Since(20) is ok below the floor Reset set")
	}
	if got, ok := tl.Since(100); !ok || len(got) != 0 {
		t.Fatalf("Since(100) = %v %v, want nothing held", got, ok)
	}
	if _, ok := tl.Newest(); ok {
		t.Fatal("Reset kept an item")
	}
	tl.Append(110)
	if got, ok := tl.Since(100); !ok || len(got) != 1 || got[0] != 110 {
		t.Fatalf("Since(100) after an append = %v %v", got, ok)
	}
}

func TestFloorIsTheNewestDroppedCommit(t *testing.T) {
	tl := New[item](2, unbounded)
	tl.Raise(5)
	tl.Append(10)
	tl.Append(20)
	if got := tl.Floor(); got != 5 {
		t.Fatalf("floor %v before a drop, want the raised 5", got)
	}
	tl.Append(30)
	if got := tl.Floor(); got != 10 {
		t.Fatalf("floor %v, want the dropped 10", got)
	}
}

func TestWakeClosesChangedWithoutAnItem(t *testing.T) {
	tl := New[item](1, unbounded)
	ch := tl.Changed()
	tl.Wake()
	<-ch
	if _, ok := tl.Newest(); ok {
		t.Fatal("Wake added an item")
	}
}

func TestAppendReturnsTheDroppedItem(t *testing.T) {
	tl := New[item](2, unbounded)
	for _, l := range []item{10, 20} {
		if dropped := tl.Append(l); len(dropped) != 0 {
			t.Fatalf("appending %v dropped %v", l, dropped)
		}
	}
	if dropped := tl.Append(30); len(dropped) != 1 || dropped[0] != 10 {
		t.Fatalf("dropped %v, want 10", dropped)
	}
}

func TestTheTailIsBoundedByBytesAndKeepsTheNewest(t *testing.T) {
	tl := New[item](10, 7)
	tl.Append(10)
	tl.Append(20)
	tl.Append(30)
	// 1, 2 and 3 bytes: all fit in 7. Then 40 takes 4, so 10 and 20 go.
	if dropped := tl.Append(40); len(dropped) != 2 || dropped[0] != 10 || dropped[1] != 20 {
		t.Fatalf("dropped %v, want 10 and 20", dropped)
	}
	if got, ok := tl.Since(20); !ok || len(got) != 2 || got[0] != 30 {
		t.Fatalf("Since(20) = %v %v", got, ok)
	}
	if _, ok := tl.Since(19); ok {
		t.Fatal("Since(19) is ok though 20 was dropped")
	}
	// One item past the bound alone is still kept, the newest.
	if dropped := tl.Append(900); len(dropped) != 2 {
		t.Fatalf("dropped %v, want 30 and 40", dropped)
	}
	if got, ok := tl.Newest(); !ok || got != 900 {
		t.Fatalf("newest %v", got)
	}
}
