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

type CellPinStore interface {
	Join(ctx context.Context, groupID int64, capacity int) (CellWaiter, error)
	Wake(context.Context, int64) error
	Lookup(context.Context, CellSessionKey) (int64, error)
	Claim(context.Context, CellSessionKey, int64) (int64, error)
	Renew(context.Context, CellSessionKey, int64) error
	IsCellGroup(context.Context, int64) (bool, error)
	Prune(context.Context) error
}
