// Copyright © 2025-2026 Prabhjot Singh Sethi, All Rights reserved
// Author: Prabhjot Singh Sethi <prabhjot.sethi@gmail.com>

package db

import (
	"context"
	base "errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// fakeEvent is one event of a fake stream; bad marks one that fails to decode
type fakeEvent struct {
	op    string
	token string
	bad   bool
}

// fakeStream replays events, then ends with err
type fakeStream struct {
	events []fakeEvent
	err    error
	pos    int
	token  bson.Raw
	closed bool
	// onEnd runs when the stream runs out of events, before Next returns
	onEnd func()
}

func tok(s string) bson.Raw {
	if s == "" {
		return nil
	}
	b, _ := bson.Marshal(bson.M{"_data": s})
	return b
}

func tokStr(t bson.Raw) string {
	if t == nil {
		return ""
	}
	return t.Lookup("_data").StringValue()
}

func (s *fakeStream) Next(ctx context.Context) bool {
	if s.pos >= len(s.events) {
		if s.onEnd != nil {
			s.onEnd()
		}
		return false
	}
	s.token = tok(s.events[s.pos].token)
	s.pos++
	return true
}

func (s *fakeStream) Decode(val any) error {
	if s.events[s.pos-1].bad {
		return base.New("decode failed")
	}
	*(val.(*string)) = s.events[s.pos-1].op
	return nil
}

func (s *fakeStream) ResumeToken() bson.Raw           { return s.token }
func (s *fakeStream) Err() error                      { return s.err }
func (s *fakeStream) ID() int64                       { return 1 }
func (s *fakeStream) Close(ctx context.Context) error { s.closed = true; return nil }

// openResult is what the fake opener returns on one call
type openResult struct {
	stream *fakeStream
	err    error
}

type loopHarness struct {
	t       *testing.T
	results []openResult
	tokens  []string // token passed to each open
	ops     []string
	clock   time.Time
	sleeps  []time.Duration
	resyncs int
	loop    *watchLoop
}

func newHarness(t *testing.T, results ...openResult) *loopHarness {
	h := &loopHarness{t: t, results: results, clock: time.Unix(1000, 0)}
	open := func(ctx context.Context, token bson.Raw) (changeStream, error) {
		h.tokens = append(h.tokens, tokStr(token))
		if len(h.results) == 0 {
			t.Fatalf("unexpected open #%d", len(h.tokens))
		}
		r := h.results[0]
		h.results = h.results[1:]
		if r.err != nil {
			return nil, r.err
		}
		return r.stream, nil
	}
	handle := func(s changeStream) (string, error) {
		var op string
		if err := s.Decode(&op); err != nil {
			return "", err
		}
		h.ops = append(h.ops, op)
		return op, nil
	}
	h.loop = newWatchLoop(open, handle)
	h.loop.now = func() time.Time { return h.clock }
	// sleeping advances the fake clock
	h.loop.sleep = func(ctx context.Context, d time.Duration) bool {
		h.sleeps = append(h.sleeps, d)
		h.clock = h.clock.Add(d)
		return ctx.Err() == nil
	}
	// no jitter: wait the full bound
	h.loop.jitter = func(n int64) int64 { return n - 1 }
	h.loop.onResync = func(ctx context.Context) { h.resyncs++ }
	return h
}

var (
	errNotPrimary = mongo.CommandError{Code: 10107, Message: "not primary"}
	errHistory    = mongo.CommandError{Code: codeChangeStreamHistoryLost, Message: "history lost"}
	errAuth       = mongo.CommandError{Code: codeUnauthorized, Message: "unauthorized"}
	errUnknown    = mongo.CommandError{Code: 99999, Message: "unknown"}
)

func eqStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestWatchLoopResumesFromLastToken(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	last := &fakeStream{events: []fakeEvent{{op: "update", token: "t3"}}}
	last.onEnd = cancel
	h := newHarness(t,
		openResult{stream: &fakeStream{
			events: []fakeEvent{{op: "insert", token: "t1"}, {op: "update", token: "t2"}},
			err:    errNotPrimary,
		}},
		openResult{err: errNotPrimary},
		openResult{stream: last},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"", "t2", "t2"}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
	if want := []string{"insert", "update", "update"}; !eqStrings(h.ops, want) {
		t.Errorf("ops = %v, want %v", h.ops, want)
	}
	if h.resyncs != 0 {
		t.Errorf("resyncs = %d, want 0", h.resyncs)
	}
	hl := h.loop.Health()
	if hl.State != StreamStopped || hl.Resumes != 1 {
		t.Errorf("health = %+v, want stopped with 1 resume", hl)
	}
	// backoff doubles per failed attempt: 0.5 s then 1 s
	if want := []time.Duration{500 * time.Millisecond, time.Second}; len(h.sleeps) != 2 || h.sleeps[0] != want[0] || h.sleeps[1] != want[1] {
		t.Errorf("sleeps = %v, want %v", h.sleeps, want)
	}
	if !last.closed {
		t.Errorf("stream not closed")
	}
}

func TestWatchLoopBackoffCapAndReset(t *testing.T) {
	w := newWatchLoop(nil, nil)
	w.jitter = func(n int64) int64 { return n - 1 }
	cases := map[int]time.Duration{
		0:  500 * time.Millisecond,
		1:  time.Second,
		5:  16 * time.Second,
		6:  30 * time.Second,
		40: 30 * time.Second,
	}
	for n, want := range cases {
		if got := w.backoff(n); got != want {
			t.Errorf("backoff(%d) = %v, want %v", n, got, want)
		}
	}
	w.jitter = func(n int64) int64 { return 0 }
	if got := w.backoff(3); got != 0 {
		t.Errorf("full jitter lower bound = %v, want 0", got)
	}
}

func TestWatchLoopHistoryLostResyncs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{events: []fakeEvent{{op: "insert", token: "n1"}}}
	after.onEnd = cancel
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errHistory}},
		openResult{stream: after},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	// the reopen after history lost starts from now, without the token
	if want := []string{"", ""}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
	if h.resyncs != 1 || h.loop.Health().Resyncs != 1 {
		t.Errorf("resyncs = %d (health %d), want 1", h.resyncs, h.loop.Health().Resyncs)
	}
}

func TestWatchLoopInvalidateResyncs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{}
	after.onEnd = cancel
	h := newHarness(t,
		// server closes the cursor after invalidate, without an error
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "drop", token: "t1"}, {op: "invalidate", token: "t2"}}}},
		openResult{stream: after},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"", ""}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v (no resume after invalidate)", h.tokens, want)
	}
	if h.resyncs != 1 {
		t.Errorf("resyncs = %d, want 1", h.resyncs)
	}
}

func TestWatchLoopCursorClosedWithoutErrorResumes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{}
	after.onEnd = cancel
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}}},
		openResult{stream: after},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"", "t1"}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
	if h.resyncs != 0 {
		t.Errorf("resyncs = %d, want 0", h.resyncs)
	}
}

func TestWatchLoopBudgetExhaustedResyncs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results := []openResult{
		{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errNotPrimary}},
	}
	// waits of 0.5, 1, 2, 4, 8 and 16 s, then 30 s capped: the 5 min budget
	// runs out once 31.5+30*n > 300, at n = 9, so the end of open #16 is
	// the first past the budget
	for i := 0; i < 20; i++ {
		results = append(results, openResult{err: errNotPrimary})
	}
	h := newHarness(t, results...)
	h.loop.resumeBudget = 5 * time.Minute
	// after the budget, opens succeed
	var lostAt int
	h.loop.onResync = func(ctx context.Context) {
		h.resyncs++
		cancel()
	}
	origOpen := h.loop.open
	h.loop.open = func(ctx context.Context, token bson.Raw) (changeStream, error) {
		if token == nil && len(h.tokens) > 0 {
			lostAt = len(h.tokens)
			h.tokens = append(h.tokens, "")
			return &fakeStream{}, nil
		}
		return origOpen(ctx, token)
	}
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if h.resyncs != 1 {
		t.Fatalf("resyncs = %d, want 1", h.resyncs)
	}
	var waited time.Duration
	for _, d := range h.sleeps[:len(h.sleeps)-1] {
		waited += d
	}
	if waited < 5*time.Minute {
		t.Errorf("gave up after %v of waiting, before the 5 min budget", waited)
	}
	if lostAt != 16 {
		t.Errorf("continuity lost after open #%d, want 16", lostAt)
	}
	for _, s := range h.tokens[1:lostAt] {
		if s != "t1" {
			t.Errorf("reopen within budget used token %q, want t1", s)
		}
	}
}

func TestWatchLoopUnknownErrorRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{}
	after.onEnd = cancel
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errUnknown}},
		openResult{stream: after},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"", "t1"}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
}

func TestWatchLoopFatalReturnsError(t *testing.T) {
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errAuth}},
	)
	err := h.loop.run(context.Background())
	var cmdErr mongo.CommandError
	if !base.As(err, &cmdErr) || cmdErr.Code != codeUnauthorized {
		t.Fatalf("run returned %v, want %v", err, errAuth)
	}
	if hl := h.loop.Health(); hl.State != StreamFailed || hl.LastErr == nil {
		t.Errorf("health = %+v, want failed with the auth error", hl)
	}
	if len(h.sleeps) != 0 {
		t.Errorf("slept %v before failing", h.sleeps)
	}
}

func TestWatchLoopFatalOnOpen(t *testing.T) {
	h := newHarness(t, openResult{err: mongo.CommandError{Code: codeBadPipelineStage1}})
	if err := h.loop.run(context.Background()); err == nil {
		t.Fatalf("run returned nil for a bad pipeline")
	}
}

func TestWatchLoopTokenRejectedOnResumeResyncs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{}
	after.onEnd = cancel
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errNotPrimary}},
		openResult{err: mongo.CommandError{Code: codeFailedToParse}},
		openResult{stream: after},
	)
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"", "t1", ""}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
	if h.resyncs != 1 {
		t.Errorf("resyncs = %d, want 1", h.resyncs)
	}
}

func TestWatchLoopDecodeErrorSkipsEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &fakeStream{events: []fakeEvent{
		{op: "insert", token: "t1"},
		{bad: true, token: "t2"},
		{op: "delete", token: "t3"},
	}}
	s.onEnd = cancel
	h := newHarness(t, openResult{stream: s})
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if want := []string{"insert", "delete"}; !eqStrings(h.ops, want) {
		t.Errorf("ops = %v, want %v", h.ops, want)
	}
	if hl := h.loop.Health(); hl.Skipped != 1 || hl.State != StreamStopped {
		t.Errorf("health = %+v, want 1 skipped, stopped", hl)
	}
}

func TestWatchLoopStopsWhenCancelledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	h := newHarness(t, openResult{err: errNotPrimary})
	h.loop.sleep = func(c context.Context, d time.Duration) bool {
		cancel()
		return false
	}
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if hl := h.loop.Health(); hl.State != StreamStopped {
		t.Errorf("state = %v, want stopped", hl.State)
	}
}

func TestWatchLoopClientClosedStops(t *testing.T) {
	h := newHarness(t, openResult{stream: &fakeStream{err: mongo.ErrClientDisconnected}})
	if err := h.loop.run(context.Background()); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if hl := h.loop.Health(); hl.State != StreamStopped {
		t.Errorf("state = %v, want stopped", hl.State)
	}
}

func TestWatchLoopStateWhileResuming(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &fakeStream{}
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errNotPrimary}},
		openResult{stream: after},
	)
	var seen []StreamState
	h.loop.sleep = func(c context.Context, d time.Duration) bool {
		seen = append(seen, h.loop.Health().State)
		return true
	}
	after.onEnd = func() {
		seen = append(seen, h.loop.Health().State)
		cancel()
	}
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if len(seen) != 2 || seen[0] != StreamResuming || seen[1] != StreamLive {
		t.Errorf("states = %v, want [resuming live]", seen)
	}
}

func TestWatchLoopContinuityLostWithoutResyncFails(t *testing.T) {
	h := newHarness(t,
		openResult{stream: &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errHistory}},
	)
	h.loop.onResync = nil
	err := h.loop.run(context.Background())
	if !base.Is(err, errContinuityLost) {
		t.Fatalf("run returned %v, want errContinuityLost", err)
	}
	if hl := h.loop.Health(); hl.State != StreamFailed {
		t.Errorf("state = %v, want failed", hl.State)
	}
	if len(h.tokens) != 1 {
		t.Errorf("reopened %d times after losing continuity without a resync", len(h.tokens)-1)
	}
}

func TestWatchLoopUsesFirstStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := &fakeStream{events: []fakeEvent{{op: "insert", token: "t1"}}, err: errNotPrimary}
	after := &fakeStream{}
	after.onEnd = cancel
	h := newHarness(t, openResult{stream: after})
	h.loop.first = first
	if err := h.loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	// only the reopen goes through open, with the first stream's token
	if want := []string{"t1"}; !eqStrings(h.tokens, want) {
		t.Errorf("open tokens = %v, want %v", h.tokens, want)
	}
}
