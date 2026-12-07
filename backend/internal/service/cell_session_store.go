package service

import (
	"context"
	"errors"
)

// Group and ID identify the route; User is the authenticated owner, never a client header.
type CellSessionKey struct {
	Group, User int64
	ID          string
}

var ErrCellSessionOwner = errors.New("conversation not resumable")

type CellWaiter interface {
	First(context.Context) (bool, error)
	Wait(context.Context) error
	Close()
}

// CellPost identifies the exact admitted POST. Fence protects a newer segment
// against late completion/cleanup from an older HTTP request.
type CellPost struct {
	Continuation bool
	Key          CellSessionKey
	Account      int64
	Target       [32]byte
	Fence        string
	CountOnly    bool
	New          bool
	SideRequest  bool // A stateless request selected before a session binding exists.
}

type CellGroupMode int

const (
	CellGroupOrdinary CellGroupMode = iota
	CellGroupDedicated
	CellGroupMixed
)

type CellPinStore interface {
	Admitted(context.Context, int64, [32]byte) (bool, error)
	Begin(context.Context, CellPost, bool) error
	Accept(context.Context, CellPost) error
	Finish(context.Context, CellPost, bool) error
	ToolWait(context.Context, CellPost) error
	Join(ctx context.Context, groupID int64, capacity int) (CellWaiter, error)
	Wake(context.Context, int64) error
	Lookup(context.Context, CellSessionKey) (int64, error)
	GroupMode(context.Context, int64, string) (CellGroupMode, error)
	CellIDs(context.Context, int64) ([]int64, error)
	Prune(context.Context) error
}
