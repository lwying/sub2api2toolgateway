package service

import (
	"context"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// Group and ID identify the route; User is the authenticated owner, never a client header.
type CellSessionKey = cellgateway.SessionKey

var ErrCellSessionOwner = cellgateway.ErrCellSessionOwner

type CellWaiter interface {
	First(context.Context) (bool, error)
	Wait(context.Context) error
	Close()
}

// CellPost identifies the exact admitted POST. Fence protects a newer segment
// against late completion/cleanup from an older HTTP request.
// Aliased directly to cellgateway.CellPost so service, cellgateway, and repository
// share one canonical struct with zero hand-written field copies.
type CellPost = cellgateway.CellPost

type CellGroupMode int

const (
	CellGroupOrdinary CellGroupMode = iota
	CellGroupDedicated
	CellGroupMixed
)

// CellActivitySnapshot summarizes current active holds, total non-expired physical
// holds (including terminal_seen 5-minute short fences), and recent (2h) distinct
// users for a single Cell account (zero PostgreSQL schema migrations).
type CellActivitySnapshot struct {
	ActiveHolds           int
	TotalHolds            int
	Recent2hDistinctUsers int
}

// CellWarmAffinityEntry describes one candidate Cell in a user's affinity history.
type CellWarmAffinityEntry = cellgateway.WarmAffinityEntry
