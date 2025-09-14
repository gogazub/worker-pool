package main

import (
	"sync"
)

type WorkerPool struct {
	submitCh chan req    // сама очередь
	workCh   chan func() // небуферизированный канан для передачи тасок из очереди воркерам. Нужен для остановки с дропом очереди
	stopNow  chan struct{}

	wgWorkers sync.WaitGroup
	wgTasks   sync.WaitGroup

	mu          sync.Mutex
	closed      bool
	closeSubmit sync.Once
	stopOnce    sync.Once
}

type req struct {
	fn   func()
	done chan struct{} //  в SubmitWait ждем сигнала из done, тогда таска завершится
}

const defaultQueueCap = 1024

func NewWorkerPool(numberOfWorkers int) *WorkerPool {
	if numberOfWorkers <= 0 {
		numberOfWorkers = 1
	}
	wp := &WorkerPool{
		submitCh: make(chan req, defaultQueueCap),
		workCh:   make(chan func()),
		stopNow:  make(chan struct{}),
	}

	// диспетчер готовит таски из очереди для передачи воркерам и обрабатыввает остановку
	go wp.dispatch()

	wp.wgWorkers.Add(numberOfWorkers)
	for i := 0; i < numberOfWorkers; i++ {
		go func() {
			defer wp.wgWorkers.Done()
			for fn := range wp.workCh {
				if fn != nil {
					fn()
				}
			}
		}()
	}

	return wp
}

// Submit — добавить таску в пул (без ожидания завершения).
// После Stop/StopWait новые задачи игнорируются.
func (wp *WorkerPool) Submit(task func()) {
	if task == nil {
		return
	}
	wp.mu.Lock()
	defer wp.mu.Unlock()
	if wp.closed {
		return
	}
	wp.submitCh <- req{fn: task}
}

// SubmitWait — добавить таску и дождаться её окончания.
// Если к моменту Stop задача ещё не начала выполняться, она будет отменена,
// а ожидание — корректно завершено.
func (wp *WorkerPool) SubmitWait(task func()) {
	if task == nil {
		return
	}
	done := make(chan struct{})
	wp.mu.Lock()
	if wp.closed {
		wp.mu.Unlock()
		return
	}
	wp.submitCh <- req{fn: task, done: done}
	wp.mu.Unlock()
	<-done
}

// Stop — «жёсткая» остановка: завершаем ТОЛЬКО уже исполняемые задачи.
// Всё, что стоит в очереди и ещё не началось, отбрасываем.
func (wp *WorkerPool) Stop() {
	wp.mu.Lock()
	if wp.closed {
		wp.mu.Unlock()
		wp.wgWorkers.Wait()
		return
	}
	wp.closed = true
	wp.mu.Unlock()

	wp.stopOnce.Do(func() { close(wp.stopNow) })
	wp.wgWorkers.Wait()
}

// StopWait — «мягкая» остановка: дожидаемся выполнения всех задач,
// включая лежащие в очереди.
func (wp *WorkerPool) StopWait() {
	wp.mu.Lock()
	if wp.closed {
		wp.mu.Unlock()
		wp.wgWorkers.Wait()
		return
	}
	wp.closed = true
	wp.closeSubmit.Do(func() { close(wp.submitCh) })
	wp.mu.Unlock()

	wp.wgWorkers.Wait()
}

func (wp *WorkerPool) dispatch() {
	for {
		select {
		case r, ok := <-wp.submitCh:
			if !ok {
				// очередь закрыта, ждем завершения тасок
				wp.wgTasks.Wait()
				close(wp.workCh)
				return
			}

			wrapper := func(fn func(), done chan struct{}) func() {
				return func() {
					defer wp.wgTasks.Done()
					fn()
					if done != nil {
						close(done)
					}
				}
			}

			wp.wgTasks.Add(1)
			select {
			case wp.workCh <- wrapper(r.fn, r.done):
			case <-wp.stopNow:
				wp.wgTasks.Done()
				if r.done != nil {
					close(r.done)
				}
				wp.drainSubmissions()
				close(wp.workCh)
				return
			}

		case <-wp.stopNow:
			wp.drainSubmissions()
			close(wp.workCh)
			return
		}
	}
}

func (wp *WorkerPool) drainSubmissions() {
	for {
		select {
		case r := <-wp.submitCh:
			if r.done != nil {
				close(r.done)
			}
		default:
			return
		}
	}
}
