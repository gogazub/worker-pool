package main

import (
	"sync/atomic"
	"testing"
	"time"
)

func tiny() { time.Sleep(10 * time.Millisecond) }

func TestSubmitRunsTasks(t *testing.T) {
	wp := NewWorkerPool(3)
	defer wp.StopWait()

	var cnt int32
	for i := 0; i < 100; i++ {
		wp.Submit(func() {
			atomic.AddInt32(&cnt, 1)
		})
	}
	wp.StopWait()

	if got := atomic.LoadInt32(&cnt); got != 100 {
		t.Fatalf("expected 100 tasks done, got %d", got)
	}
}

func TestSubmitWaitBlocksUntilDone(t *testing.T) {
	wp := NewWorkerPool(1)
	defer wp.StopWait()

	start := time.Now()
	wp.SubmitWait(func() {
		time.Sleep(50 * time.Millisecond)
	})
	elapsed := time.Since(start)

	if elapsed < 45*time.Millisecond {
		t.Fatalf("SubmitWait returned too early: %v", elapsed)
	}
}

func TestStopDropsQueuedTasks(t *testing.T) {
	wp := NewWorkerPool(1)

	var started, finished int32
	startedCh := make(chan struct{})

	wp.Submit(func() {
		atomic.AddInt32(&started, 1)
		close(startedCh)
		time.Sleep(120 * time.Millisecond)
		atomic.AddInt32(&finished, 1)
	})

	<-startedCh

	for i := 0; i < 50; i++ {
		wp.Submit(func() {
			atomic.AddInt32(&started, 1)
			atomic.AddInt32(&finished, 1)
		})
	}

	wp.Stop()

	if s := atomic.LoadInt32(&started); s != 1 {
		t.Fatalf("Stop should drop queued tasks; started=%d want=1", s)
	}
	if f := atomic.LoadInt32(&finished); f != 1 {
		t.Fatalf("Only the running task must finish; finished=%d want=1", f)
	}
}

func TestStopWaitFinishesAll(t *testing.T) {
	wp := NewWorkerPool(2)

	var finished int32
	for i := 0; i < 40; i++ {
		wp.Submit(func() {
			tiny()
			atomic.AddInt32(&finished, 1)
		})
	}

	wp.StopWait()

	if got := atomic.LoadInt32(&finished); got != 40 {
		t.Fatalf("StopWait must finish all tasks; got=%d want=40", got)
	}
}

func TestSubmitAfterStopDoesNothing(t *testing.T) {
	wp := NewWorkerPool(1)

	wp.Stop()

	var ran int32
	wp.Submit(func() { atomic.AddInt32(&ran, 1) })
	wp.SubmitWait(func() { atomic.AddInt32(&ran, 1) })

	time.Sleep(30 * time.Millisecond)

	if got := atomic.LoadInt32(&ran); got != 0 {
		t.Fatalf("tasks must not run after Stop; ran=%d", got)
	}
}
