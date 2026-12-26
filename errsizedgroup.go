package syncs

import (
	"fmt"
	"slices"
	"strings"
	"sync"
)

// ErrSizedGroup is a SizedGroup with error control. Works like errgroup.Group, but Wait returns all collected errors.
// TermOnErr adds early termination. Thread safe.
// Use NewErrSizedGroup to make it, the zero value is not usable.
type ErrSizedGroup struct {
	options
	wg   sync.WaitGroup
	sema Locker

	err     *MultiError
	errOnce sync.Once
}

// NewErrSizedGroup makes wait group with limited size alive goroutines.
// By default, all goroutines will be started but will wait inside.
// To limit the number of goroutines use the Preemptive option.
// TermOnErr will skip (won't start) all other goroutines if any error returned.
func NewErrSizedGroup(size int, options ...GroupOption) *ErrSizedGroup {
	res := ErrSizedGroup{
		sema: NewSemaphore(size),
		err:  new(MultiError),
	}

	for _, opt := range options {
		opt(&res.options)
	}

	return &res
}

// Go calls the given function in a new goroutine.
// With TermOnErr, calls not started by the time of the first error are skipped, and the running ones finish.
// Wait returns all collected errors as *MultiError.
// With Context, a call not started by the time ctx is canceled is skipped, with or without termOnError,
// and ctx.Err() is recorded once. Calls already running are not interrupted and keep their own errors.
func (g *ErrSizedGroup) Go(f func() error) {
	if g.recordCancellation() {
		return
	}

	g.wg.Add(1)
	if g.preLock && !lockOrDiscard(g.sema, g.discardIfFull) {
		g.wg.Done()
		return
	}

	go func() {
		defer g.wg.Done()
		if !g.preLock {
			g.sema.Lock()
		}
		defer g.sema.Unlock()

		// record cancellation even if a callback error already stopped the group
		if g.recordCancellation() {
			return
		}
		if g.termOnError && g.err.ErrorOrNil() != nil {
			return
		}

		if err := f(); err != nil {
			g.err.append(err)
		}
	}()
}

// recordCancellation reports whether ctx is canceled and records its error the first time.
func (g *ErrSizedGroup) recordCancellation() bool {
	if g.ctx == nil {
		return false
	}
	select {
	case <-g.ctx.Done():
		g.errOnce.Do(func() { g.err.append(g.ctx.Err()) })
		return true
	default:
		return false
	}
}

// Wait blocks until all function calls from the Go method have returned, then
// returns all errors (if any) wrapped with multierror from them.
func (g *ErrSizedGroup) Wait() error {
	g.wg.Wait()
	return g.err.ErrorOrNil()
}

// MultiError is a thread safe container for multi-error type that implements error interface
type MultiError struct {
	errors []error
	lock   sync.Mutex
}

func (m *MultiError) append(err error) {
	m.lock.Lock()
	m.errors = append(m.errors, err)
	m.lock.Unlock()
}

// ErrorOrNil returns nil if no errors or multierror if errors occurred
func (m *MultiError) ErrorOrNil() error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if len(m.errors) == 0 {
		return nil
	}
	return m
}

// Error returns multi-error string
func (m *MultiError) Error() string {
	m.lock.Lock()
	defer m.lock.Unlock()
	if len(m.errors) == 0 {
		return ""
	}

	errs := []string{}

	for n, e := range m.errors {
		errs = append(errs, fmt.Sprintf("[%d] {%s}", n, e.Error()))
	}
	return fmt.Sprintf("%d error(s) occurred: %s", len(m.errors), strings.Join(errs, ", "))
}

// Errors returns all errors collected
func (m *MultiError) Errors() []error {
	m.lock.Lock()
	defer m.lock.Unlock()
	return slices.Clone(m.errors)
}

// Unwrap returns all errors collected, allows errors.Is and errors.As to match any of them
func (m *MultiError) Unwrap() []error {
	return m.Errors()
}
