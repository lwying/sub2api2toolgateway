package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type pbcT02WireEchoAdminService struct {
	service.AdminService
	rawInput []byte
}

func (s *pbcT02WireEchoAdminService) SyncToolGatewayCells(_ context.Context, input *service.ToolGatewaySyncInput) (*service.ToolGatewaySyncResult, error) {
	b, _ := json.Marshal(input)
	s.rawInput = b
	return &service.ToolGatewaySyncResult{
		NodeID:  input.NodeID,
		Updated: len(input.Cells),
		Items: []service.ToolGatewaySyncItemResult{
			{
				CellID:      input.Cells[0].CellID,
				AccountID:   201,
				Schedulable: true,
				Action:      "updated",
			},
		},
	}, nil
}

func TestPBCT02_SyncHandlerPreservesCarryoverReceiptsWireContract(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &pbcT02WireEchoAdminService{}
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	const carryID = "agw-carry:cell-01:abcdef0123456789:5"
	body := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://198.51.100.10:8443",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [
			{
				"cell_id": "cell-01",
				"carryover_receipts": [
					{
						"carryover_id": "` + carryID + `",
						"session_id": "sess-123",
						"model": "claude-sonnet-5",
						"input_tokens": 1200,
						"output_tokens": 40770,
						"cache_read_input_tokens": 286268,
						"cache_creation_input_tokens": 37899,
						"cache_creation_5m_tokens": 37899,
						"cache_creation_1h_tokens": 0,
						"observed_at": "2026-12-28T10:00:00Z"
					}
				]
			}
		]
	}`

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	h.SyncToolGatewayCells(c)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// Input DTO must preserve carryover_receipts across JSON decode -> service boundary.
	var decoded struct {
		Cells []struct {
			CarryoverReceipts []struct {
				CarryoverID  string `json:"carryover_id"`
				OutputTokens int64  `json:"output_tokens"`
			} `json:"carryover_receipts"`
		} `json:"cells"`
	}
	require.NoError(t, json.Unmarshal(svc.rawInput, &decoded))
	require.Len(t, decoded.Cells, 1)
	require.Len(t, decoded.Cells[0].CarryoverReceipts, 1, "carryover_receipts dropped by ToolGatewaySyncCellInput")
	require.Equal(t, carryID, decoded.Cells[0].CarryoverReceipts[0].CarryoverID)
	require.Equal(t, int64(40770), decoded.Cells[0].CarryoverReceipts[0].OutputTokens)
}
