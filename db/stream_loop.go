// Copyright © 2025-2026 Prabhjot Singh Sethi, All Rights reserved
// Author: Prabhjot Singh Sethi <prabhjot.sethi@gmail.com>

package db

import (
	"context"
	base "errors"
	"log"
	"math/rand/v2"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// StreamState is where a change stream watched by the library stands
type StreamState int

const (
	// StreamLive: events are being delivered
	StreamLive StreamState = iota
	// StreamResuming: the stream ended and is being reopened from its last
	// resume token, no event has been missed so far
	StreamResuming
	// StreamResyncing: the stream could not be resumed, events may have been
	// missed and the resync hook is running
	StreamResyncing
	// StreamFailed: the stream ended with an error retrying cannot fix
	StreamFailed
	// StreamStopped: the stream ended because its context ended or the
	// client was closed
	StreamStopped
)

func (s StreamState) String() string {
	switch s {
	case StreamLive:
		return "live"
	case StreamResuming:
		return "resuming"
	case StreamResyncing:
		return "resyncing"
	case StreamFailed:
		return "failed"
	case StreamStopped:
		return "stopped"
	}
	return "invalid"
}

// StreamHealth is a snapshot of a watched change stream, for readiness
// reporting and metrics
type StreamHealth struct {
	State StreamState
	// Since is when the stream entered State
	Since time.Time
	// LastEvent is when the last event was delivered
	LastEvent time.Time
	// Resumes counts reopens from a resume token
	Resumes int
	// Resyncs counts times continuity was lost and the resync hook ran
	Resyncs int
	// Skipped counts events dropped because they could not be decoded
	Skipped int
	// LastErr is the error that last ended the stream
	LastErr error
}

// changeStream is the part of *mongo.ChangeStream the watch loop uses, so
// the loop can be tested without a server
type changeStream interface {
	Next(ctx context.Context) bool
	Decode(val any) error
	ResumeToken() bson.Raw
	Err() error
	ID() int64
	Close(ctx context.Context) error
}

// streamOpener opens a change stream, resuming after token when it is not
// nil, otherwise from now (or from where the caller asked the first open to
// start)
type streamOpener func(ctx context.Context, token bson.Raw) (changeStream, error)

// eventHandler handles one event of a stream. It returns the event's
// operationType. A non-nil error means the event could not be decoded; the
// loop skips it and keeps the stream open.
type eventHandler func(stream changeStream) (string, error)

// default bounds of the watch loop, design choices to be tuned from
// failover measurements
const (
	defaultBackoffBase  = 500 * time.Millisecond
	defaultBackoffCap   = 30 * time.Second
	defaultResumeBudget = 5 * time.Minute
)

// errContinuityLost ends a watch loop that lost continuity and has no
// resync hook to make up for the events it may have missed
var errContinuityLost = base.New("change stream lost continuity and no resync is registered")

// watchLoop keeps one change stream delivering events across failovers:
// it reopens from the last resume token with jittered backoff while the
// cluster recovers, and resyncs once events may have been missed
type watchLoop struct {
	open   streamOpener
	handle eventHandler
	// onResync runs after continuity was lost and the stream was reopened
	// from now, so the consumer can reload what it may have missed; changes
	// made while it runs are delivered after it returns. Without it, a loss
	// of continuity ends the loop with errContinuityLost, since nothing
	// would make up for the missed events.
	onResync func(ctx context.Context)
	// first is a stream already opened by the caller, used for the first
	// iteration instead of calling open
	first changeStream

	backoffBase  time.Duration
	backoffCap   time.Duration
	resumeBudget time.Duration

	// replaceable for tests
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) bool
	jitter func(n int64) int64

	mu     sync.Mutex
	health StreamHealth
}

func newWatchLoop(open streamOpener, handle eventHandler) *watchLoop {
	return &watchLoop{
		open:         open,
		handle:       handle,
		backoffBase:  defaultBackoffBase,
		backoffCap:   defaultBackoffCap,
		resumeBudget: defaultResumeBudget,
		now:          time.Now,
		sleep:        sleepCtx,
		jitter:       rand.Int64N,
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Health returns a snapshot of the stream
func (w *watchLoop) Health() StreamHealth {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.health
}

func (w *watchLoop) setState(s StreamState, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.health.State != s || w.health.Since.IsZero() {
		w.health.State = s
		w.health.Since = w.now()
	}
	if err != nil {
		w.health.LastErr = err
	}
}

func (w *watchLoop) update(fn func(h *StreamHealth)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	fn(&w.health)
}

// backoff returns the wait before reopen attempt n (from 0): full jitter
// over base*2^n, capped
func (w *watchLoop) backoff(n int) time.Duration {
	d := w.backoffCap
	if n < 32 {
		if e := w.backoffBase << n; e > 0 && e < d {
			d = e
		}
	}
	return time.Duration(w.jitter(int64(d) + 1))
}

// run delivers events until the stream stops or fails. It returns nil when
// ctx ended or the client was closed, and the error otherwise.
func (w *watchLoop) run(ctx context.Context) error {
	var (
		token      bson.Raw
		stream     changeStream
		attempt    int
		budgetFrom time.Time
		resync     bool
	)
	w.setState(StreamLive, nil)

	// continuityLost drops the token so the next open starts from now, and
	// asks for the resync hook to run once it is open
	continuityLost := func(err error) bool {
		if w.onResync == nil {
			w.setState(StreamFailed, err)
			return false
		}
		token = nil
		resync = true
		budgetFrom = time.Time{}
		attempt = 0
		w.setState(StreamResyncing, err)
		return true
	}
	lostErr := func(err error) error {
		if err == nil {
			return errContinuityLost
		}
		return base.Join(errContinuityLost, err)
	}
	// ended decides what to do after an open failed or a stream ended; it
	// returns false with the loop's result when the loop must end
	ended := func(end streamEnd) (bool, error) {
		class := classifyStreamEnd(ctx, end)
		switch class {
		case streamStopped, streamClosed:
			w.setState(StreamStopped, end.err)
			return false, nil
		case streamFatal:
			w.setState(StreamFailed, end.err)
			return false, end.err
		case streamContinuityLost:
			log.Printf("change stream lost continuity: %v", end.err)
			if !continuityLost(end.err) {
				return false, lostErr(end.err)
			}
		default:
			if budgetFrom.IsZero() {
				budgetFrom = w.now()
			}
			if w.now().Sub(budgetFrom) > w.resumeBudget {
				log.Printf("change stream resume budget exhausted: %v", end.err)
				if !continuityLost(end.err) {
					return false, lostErr(end.err)
				}
			} else if !resync {
				w.setState(StreamResuming, end.err)
			}
		}
		if !w.sleep(ctx, w.backoff(attempt)) {
			w.setState(StreamStopped, nil)
			return false, nil
		}
		attempt++
		return true, nil
	}

	for {
		var err error
		if w.first != nil {
			stream, w.first = w.first, nil
		} else {
			stream, err = w.open(ctx, token)
		}
		if err != nil {
			if ok, res := ended(streamEnd{err: err, resumedWithToken: token != nil}); !ok {
				return res
			}
			continue
		}
		if token != nil {
			w.update(func(h *StreamHealth) { h.Resumes++ })
		}
		resumedWithToken := token != nil
		if resync {
			// the stream is open from now, so changes made while the hook
			// reloads are delivered after it
			if w.onResync != nil {
				w.onResync(ctx)
			}
			resync = false
			w.update(func(h *StreamHealth) { h.Resyncs++ })
		}
		if t := stream.ResumeToken(); t != nil {
			token = t
		}
		w.setState(StreamLive, nil)

		afterInvalidate := false
		for stream.Next(ctx) {
			op, err := w.handle(stream)
			if err != nil {
				log.Printf("skipping change stream event that cannot be decoded: %s", err)
				w.update(func(h *StreamHealth) { h.Skipped++ })
			} else {
				afterInvalidate = op == "invalidate"
				w.update(func(h *StreamHealth) { h.LastEvent = w.now() })
			}
			if t := stream.ResumeToken(); t != nil {
				token = t
			}
			// an event was delivered, so the cluster has recovered
			attempt = 0
			budgetFrom = time.Time{}
			resumedWithToken = false
		}
		end := streamEnd{
			err:              stream.Err(),
			afterInvalidate:  afterInvalidate,
			resumedWithToken: resumedWithToken,
		}
		_ = stream.Close(context.Background())
		if ok, res := ended(end); !ok {
			return res
		}
	}
}
