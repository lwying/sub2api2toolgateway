package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const statusClientClosedRequest = 499

const (
	gatewayQueueFullCode        = "gateway_queue_full"
	gatewayConcurrencyLimitCode = "gateway_concurrency_limit"
)

func concurrencyErrorResponse(err error, slotType string) (int, string, string, string) {
	var waitQueueFullErr *WaitQueueFullError
	if errors.As(err, &waitQueueFullErr) {
		return http.StatusTooManyRequests, "rate_limit_error", gatewayQueueFullCode,
			"Too many pending requests, please retry later"
	}

	var concurrencyErr *ConcurrencyError
	if errors.As(err, &concurrencyErr) {
		if concurrencyErr.SlotType != "" {
			slotType = concurrencyErr.SlotType
		}
		return http.StatusTooManyRequests, "rate_limit_error", gatewayConcurrencyLimitCode,
			fmt.Sprintf("Concurrency limit exceeded for %s, please retry later", slotType)
	}

	if errors.Is(err, context.Canceled) {
		return statusClientClosedRequest, "api_error", "", "context canceled"
	}

	return http.StatusServiceUnavailable, "api_error", "", "Service temporarily unavailable, please retry later"
}

// isUserConcurrencyLimit429 reports whether a concurrency acquisition error
// represents a user-level concurrency slot/queue 429 (distinct from account-slot
// exhaustion, client cancellation, and backend Redis failures).
func isUserConcurrencyLimit429(err error, slotType string, status int) bool {
	if status != http.StatusTooManyRequests {
		return false
	}
	effectiveSlotType := strings.TrimSpace(slotType)
	var waitQueueFullErr *WaitQueueFullError
	if errors.As(err, &waitQueueFullErr) && strings.TrimSpace(waitQueueFullErr.SlotType) != "" {
		effectiveSlotType = strings.TrimSpace(waitQueueFullErr.SlotType)
	}
	var concurrencyErr *ConcurrencyError
	if errors.As(err, &concurrencyErr) && strings.TrimSpace(concurrencyErr.SlotType) != "" {
		effectiveSlotType = strings.TrimSpace(concurrencyErr.SlotType)
	}
	return effectiveSlotType == "user"
}
