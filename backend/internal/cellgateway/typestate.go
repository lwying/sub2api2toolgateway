package cellgateway

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

const ledgerSettleTimeout = 3 * time.Second

// LeaseDisposition is a compile-time sealed token proving that a SelectAndLease
// callback explicitly chose a terminal typestate transition.
type LeaseDisposition interface {
	settledByHandle()
}

type leaseSettled struct{}

func (leaseSettled) settledByHandle() {}

type segmentStage uint8

const (
	stageProvisional segmentStage = iota
	stageDispatched
	stageAccepted
	stageSettled
)

// SegmentBackendOps is the low-level storage callback table supplied by a
// CellLedgerPort adapter (PostgreSQL+Redis or in-memory) after Begin succeeds.
type SegmentBackendOps struct {
	Accept               func(ctx context.Context, post CellPost) error
	AbortOrPreBind       func(ctx context.Context, post CellPost) error
	CompleteTerminal     func(ctx context.Context, post CellPost) error
	CompleteToolWait     func(ctx context.Context, post CellPost) error
	Retain               func(ctx context.Context, post CellPost) error
	SettleParentToolWait func(ctx context.Context, post CellPost) error
	MarkTerminalKeepPost func(ctx context.Context, post CellPost) error
}

type segmentState struct {
	mu          sync.Mutex
	stage       segmentStage
	baseCtx     context.Context
	post        CellPost
	account     CellAccount
	ops         SegmentBackendOps
	abortErr    error
	fencedAmbig bool
}

func (s *segmentState) detachedContext(ctx context.Context) (context.Context, context.CancelFunc) {
	parent := ctx
	if parent == nil {
		parent = s.baseCtx
	}
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(parent), ledgerSettleTimeout)
}

func (s *segmentState) abortProvisionalLocked() {
	if s.ops.AbortOrPreBind != nil && (!s.post.CountOnly || s.post.New) {
		settleCtx, cancel := s.detachedContext(s.baseCtx)
		defer cancel()
		s.abortErr = s.ops.AbortOrPreBind(settleCtx, s.post)
	}
	s.stage = stageSettled
}

// DriveThreeStageLease executes fn under the compile-time three-stage linear
// typestate discipline:
//   - Stage 1 (ProvisionalSegment): if fn returns or panics before MarkDispatched(),
//     the provisional lease/post is automatically rolled back.
//   - Stage 2 (DispatchedSegment): once MarkDispatched() is called, any unhandled
//     error or panic defaults fail-closed to LeaveFencedAmbiguous() (never auto-abort!).
//   - Stage 3 (AcceptedSegment): once Accept() succeeds, any unhandled error or
//     panic (e.g. mid-stream crash or 90s drain timeout) likewise leaves the hold fenced.
func DriveThreeStageLease(
	ctx context.Context,
	post CellPost,
	account CellAccount,
	ops SegmentBackendOps,
	fn func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error),
) error {
	if fn == nil {
		return errors.New("cellgateway: nil SelectAndLease callback")
	}
	st := &segmentState{
		stage:   stageProvisional,
		baseCtx: ctx,
		post:    post,
		account: account,
		ops:     ops,
	}
	prov := &ProvisionalSegment{st: st}

	defer func() {
		st.mu.Lock()
		switch st.stage {
		case stageProvisional:
			// Never dispatched onto the wire: safe and mandatory to auto-rollback.
			st.abortProvisionalLocked()
		case stageDispatched, stageAccepted:
			// Post-dispatch panic or early error return: fail closed leaving hold fenced!
			st.fencedAmbig = true
			st.stage = stageSettled
		case stageSettled:
		}
		st.mu.Unlock()
	}()

	_, err := fn(ctx, prov)
	if err != nil {
		return err
	}
	st.mu.Lock()
	abortErr := st.abortErr
	st.mu.Unlock()
	return abortErr
}

// ProvisionalSegment represents Stage 1 (pre-wire) of a Cell segment lease.
// If exited without calling MarkDispatched(), the reservation is automatically rolled back.
type ProvisionalSegment struct {
	st *segmentState
}

// Post returns a snapshot of the admitted CellPost metadata.
func (p *ProvisionalSegment) Post() CellPost {
	p.st.mu.Lock()
	defer p.st.mu.Unlock()
	return p.st.post
}

// Account returns a snapshot of the leased CellAccount.
func (p *ProvisionalSegment) Account() CellAccount {
	p.st.mu.Lock()
	defer p.st.mu.Unlock()
	return p.st.account
}

// AbortBeforeSend explicitly rolls back an unsent provisional reservation.
func (p *ProvisionalSegment) AbortBeforeSend() LeaseDisposition {
	p.st.mu.Lock()
	defer p.st.mu.Unlock()
	if p.st.stage != stageProvisional {
		panic("cellgateway: AbortBeforeSend called outside ProvisionalSegment stage")
	}
	p.st.abortProvisionalLocked()
	return leaseSettled{}
}

// MarkDispatched advances the linear typestate from Stage 1 (pre-wire) to
// Stage 2 (on-wire, pre-30d-bind). After this point, automatic rollback is forbidden.
func (p *ProvisionalSegment) MarkDispatched() *DispatchedSegment {
	p.st.mu.Lock()
	defer p.st.mu.Unlock()
	if p.st.stage != stageProvisional {
		panic("cellgateway: MarkDispatched called more than once or after AbortBeforeSend")
	}
	p.st.stage = stageDispatched
	return &DispatchedSegment{st: p.st}
}

// DispatchedSegment represents Stage 2 (on-wire, pre-30d-bind) of a Cell segment lease.
// Unhandled errors or panics default fail-closed to LeaveFencedAmbiguous().
type DispatchedSegment struct {
	st *segmentState
}

// Post returns a snapshot of the admitted CellPost metadata.
func (d *DispatchedSegment) Post() CellPost {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	return d.st.post
}

// SettleBeforeBind retires a dispatched attempt before writing a 30-day sticky binding,
// permitted ONLY on dial refusal, X-AGW-Segment-Outcome: refused_before_start, or a
// fresh first-turn zero-tool terminal error (accepted + turnTerminal) so retryable
// statuses can fail over to a sibling Cell.
func (d *DispatchedSegment) SettleBeforeBind(ctx context.Context) (LeaseDisposition, error) {
	d.st.mu.Lock()
	if d.st.stage != stageDispatched {
		d.st.mu.Unlock()
		return nil, errors.New("cellgateway: SettleBeforeBind requires active DispatchedSegment")
	}
	d.st.stage = stageSettled
	post := d.st.post
	abortFn := d.st.ops.AbortOrPreBind
	settleCtx, cancel := d.st.detachedContext(ctx)
	d.st.mu.Unlock()
	defer cancel()

	if abortFn != nil && (!post.CountOnly || post.New) {
		if err := abortFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// LeaveFencedAmbiguous leaves the post and run hold fenced in the ledger when
// wire delivery outcome is unknown (ambiguous transport error, timeout, or missing outcome).
func (d *DispatchedSegment) LeaveFencedAmbiguous() LeaseDisposition {
	d.st.mu.Lock()
	defer d.st.mu.Unlock()
	if d.st.stage != stageDispatched {
		panic("cellgateway: DispatchedSegment.LeaveFencedAmbiguous called outside DispatchedSegment stage")
	}
	d.st.fencedAmbig = true
	d.st.stage = stageSettled
	return leaseSettled{}
}

// Accept confirms the reservation (writing or refreshing the 30-day session binding
// for non-stateless conversations) and advances to Stage 3 (AcceptedSegment).
func (d *DispatchedSegment) Accept(ctx context.Context) (*AcceptedSegment, error) {
	d.st.mu.Lock()
	if d.st.stage != stageDispatched {
		d.st.mu.Unlock()
		return nil, errors.New("cellgateway: Accept requires active DispatchedSegment")
	}
	post := d.st.post
	acceptFn := d.st.ops.Accept
	settleCtx, cancel := d.st.detachedContext(ctx)
	d.st.mu.Unlock()
	defer cancel()

	if acceptFn != nil {
		if err := acceptFn(settleCtx, post); err != nil {
			d.st.mu.Lock()
			if d.st.stage == stageDispatched {
				d.st.fencedAmbig = true
				d.st.stage = stageSettled
			}
			d.st.mu.Unlock()
			return nil, err
		}
	}

	d.st.mu.Lock()
	if d.st.stage != stageDispatched {
		d.st.mu.Unlock()
		return nil, errors.New("cellgateway: DispatchedSegment state changed concurrently during Accept")
	}
	d.st.stage = stageAccepted
	d.st.mu.Unlock()
	return &AcceptedSegment{st: d.st}, nil
}

// AcceptedSegment represents Stage 3 (confirmed 2xx / accepted bound run).
type AcceptedSegment struct {
	st *segmentState
}

// Post returns a snapshot of the admitted CellPost metadata.
func (a *AcceptedSegment) Post() CellPost {
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	return a.st.post
}

// CompleteTurnTerminal retires the segment upon observing turn completion.
// When SubScope && !CreatedHold (a sub-scope that joined an active parent hold),
// it automatically retains the parent hold while retiring only its own post fence.
func (a *AcceptedSegment) CompleteTurnTerminal(ctx context.Context) (LeaseDisposition, error) {
	a.st.mu.Lock()
	if a.st.stage != stageAccepted {
		a.st.mu.Unlock()
		return nil, errors.New("cellgateway: CompleteTurnTerminal requires active AcceptedSegment")
	}
	a.st.stage = stageSettled
	post := a.st.post
	retainFn := a.st.ops.Retain
	termFn := a.st.ops.CompleteTerminal
	settleCtx, cancel := a.st.detachedContext(ctx)
	a.st.mu.Unlock()
	defer cancel()

	if post.SubScope && !post.CreatedHold && (!post.New || !post.SideRequest) {
		if retainFn != nil {
			if err := retainFn(settleCtx, post); err != nil {
				return leaseSettled{}, err
			}
		}
		return leaseSettled{}, nil
	}
	if termFn != nil {
		if err := termFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// CompleteCompactionSettledParent retires this compaction sub-scope post and
// simultaneously marks the superseded parent ToolWait run_hold as terminally
// settled (deleting it immediately when zero active run_posts remain).
func (a *AcceptedSegment) CompleteCompactionSettledParent(ctx context.Context) (LeaseDisposition, error) {
	a.st.mu.Lock()
	if a.st.stage != stageAccepted {
		a.st.mu.Unlock()
		return nil, errors.New("cellgateway: CompleteCompactionSettledParent requires active AcceptedSegment")
	}
	a.st.stage = stageSettled
	post := a.st.post
	settleFn := a.st.ops.SettleParentToolWait
	termFn := a.st.ops.CompleteTerminal
	settleCtx, cancel := a.st.detachedContext(ctx)
	a.st.mu.Unlock()
	defer cancel()

	if settleFn != nil {
		if err := settleFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
		return leaseSettled{}, nil
	}
	if termFn != nil {
		if err := termFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// CompleteToolWait records client tool-wait suspension on a main turn, or — when
// SubScope && !CreatedHold — retires ONLY the sub-scope's own run_posts row without
// clobbering or overwriting the parent hold's accepted_order, fence, or tool_wait state.
func (a *AcceptedSegment) CompleteToolWait(ctx context.Context) (LeaseDisposition, error) {
	a.st.mu.Lock()
	if a.st.stage != stageAccepted {
		a.st.mu.Unlock()
		return nil, errors.New("cellgateway: CompleteToolWait requires active AcceptedSegment")
	}
	a.st.stage = stageSettled
	post := a.st.post
	waitFn := a.st.ops.CompleteToolWait
	settleCtx, cancel := a.st.detachedContext(ctx)
	a.st.mu.Unlock()
	defer cancel()

	if waitFn != nil {
		if err := waitFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// RetainActiveHold retires this segment's run_posts fence while keeping the
// active run_holds reservation alive (e.g. non-terminal 409 session_busy or legacy Cell).
func (a *AcceptedSegment) RetainActiveHold(ctx context.Context) (LeaseDisposition, error) {
	a.st.mu.Lock()
	if a.st.stage != stageAccepted {
		a.st.mu.Unlock()
		return nil, errors.New("cellgateway: RetainActiveHold requires active AcceptedSegment")
	}
	a.st.stage = stageSettled
	post := a.st.post
	retainFn := a.st.ops.Retain
	settleCtx, cancel := a.st.detachedContext(ctx)
	a.st.mu.Unlock()
	defer cancel()

	if retainFn != nil {
		if err := retainFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// MarkDisconnectFenced implements Plan A zero-migration fallback for verified
// zero-delivery disconnects when the Cell cannot confirm immediate abort (e.g.
// legacy 404/405, abort timeout, or 90s drain timeout): it retains the
// tool_gateway_run_posts row so physical concurrency remains protected by the
// 5-minute cellTerminalHoldTTL prune window, while setting terminal_seen=true
// and tool_wait=false so active admin views recover immediately.
func (a *AcceptedSegment) MarkDisconnectFenced(ctx context.Context) (LeaseDisposition, error) {
	a.st.mu.Lock()
	if a.st.stage != stageAccepted {
		a.st.mu.Unlock()
		return nil, errors.New("cellgateway: MarkDisconnectFenced requires active AcceptedSegment")
	}
	a.st.stage = stageSettled
	post := a.st.post
	markFn := a.st.ops.MarkTerminalKeepPost
	retainFn := a.st.ops.Retain
	settleCtx, cancel := a.st.detachedContext(ctx)
	a.st.mu.Unlock()
	defer cancel()

	if post.SubScope && !post.CreatedHold {
		if retainFn != nil {
			if err := retainFn(settleCtx, post); err != nil {
				return leaseSettled{}, err
			}
		}
		return leaseSettled{}, nil
	}
	if markFn != nil {
		if err := markFn(settleCtx, post); err != nil {
			return leaseSettled{}, err
		}
	}
	return leaseSettled{}, nil
}

// LeaveFencedAmbiguous leaves the accepted hold fenced in the ledger on mid-stream
// crash or 90-second disconnect drain timeout.
func (a *AcceptedSegment) LeaveFencedAmbiguous() LeaseDisposition {
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	if a.st.stage != stageAccepted {
		panic("cellgateway: AcceptedSegment.LeaveFencedAmbiguous called outside AcceptedSegment stage")
	}
	a.st.fencedAmbig = true
	a.st.stage = stageSettled
	return leaseSettled{}
}

// NewFenceUUID generates a random RFC 4122 v4 UUID string using crypto/rand (zero external deps).
func NewFenceUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
