package repository

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

func isPGUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" {
		return true
	}
	var pg interface{ SQLState() string }
	return errors.As(err, &pg) && pg.SQLState() == "23505"
}

// GetToolGatewayCellAdmissionMap returns the authoritative admission map for the
// given ToolGateway account IDs by comparing tool_gateway_cell_admissions against
// tool_gateway_target_digest(accounts.credentials, accounts.extra).
func (r *accountRepository) GetToolGatewayCellAdmissionMap(ctx context.Context, accountIDs []int64) (map[int64]bool, error) {
	admitted := make(map[int64]bool)
	if len(accountIDs) == 0 {
		return admitted, nil
	}
	seen := make(map[int64]struct{}, len(accountIDs))
	ids := make([]int64, 0, len(accountIDs))
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return admitted, nil
	}
	if r == nil || r.sql == nil {
		return nil, errors.New("cell admission lookup requires SQL connection")
	}
	rows, err := r.sql.QueryContext(ctx, `SELECT a.id
		FROM accounts a
		JOIN tool_gateway_cell_admissions c ON c.account_id = a.id
		WHERE a.id = ANY($1)
		  AND a.deleted_at IS NULL
		  AND `+sqlCellMember+`
		  AND c.target_digest = tool_gateway_target_digest(a.credentials, a.extra)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		admitted[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return admitted, nil
}

// AdmitToolGatewayCell validates that an account is an active ToolGateway Cell
// with usable plaintext or sealed credentials and upserts its current target
// digest into tool_gateway_cell_admissions inside a single transaction.
func (r *accountRepository) AdmitToolGatewayCell(parent context.Context, accountID int64) (*service.ToolGatewayAdmissionResult, error) {
	if accountID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_ACCOUNT_ID", "account id must be > 0")
	}
	db, ok := r.sql.(*sql.DB)
	if !ok {
		return nil, errors.New("cell admission requires transactional PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		platform               string
		accountType            string
		toolGatewayMode        bool
		cellID                 string
		baseURL                string
		hasPlainKey            bool
		hasSealedCreds         bool
		targetDigest           []byte
		groupIDs               pq.Int64Array
		nonResidentialTestFlag bool
	)
	err = tx.QueryRowContext(ctx, `SELECT
			a.platform,
			a.type,
			COALESCE(a.extra @> '{"tool_gateway_mode":true}'::jsonb, false),
			COALESCE(a.extra->>'cell_id', ''),
			COALESCE(a.credentials->>'base_url', ''),
			COALESCE(a.credentials->>'api_key', '') <> '',
			COALESCE(
				a.credentials ? 'cell_key_ciphertext'
				AND NOT (a.credentials ? 'api_key')
				AND COALESCE(a.credentials->>'cell_target_digest', '') ~ '^[0-9a-f]{64}$',
				false
			),
			tool_gateway_target_digest(a.credentials, a.extra),
			ARRAY(SELECT g.group_id FROM account_groups g WHERE g.account_id = a.id ORDER BY g.group_id)::text,
			(COALESCE((a.extra->>'non_residential_test')::boolean, false) AND COALESCE(a.extra->>'auth_mode', '') <> 'env')
		FROM accounts a
		WHERE a.id = $1 AND a.deleted_at IS NULL
		FOR UPDATE`, accountID).Scan(
		&platform,
		&accountType,
		&toolGatewayMode,
		&cellID,
		&baseURL,
		&hasPlainKey,
		&hasSealedCreds,
		&targetDigest,
		&groupIDs,
		&nonResidentialTestFlag,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, infraerrors.NotFound("ACCOUNT_NOT_FOUND", "Account not found")
	}
	if err != nil {
		return nil, err
	}
	if platform != service.PlatformAnthropic || accountType != service.AccountTypeAPIKey || !toolGatewayMode {
		return nil, infraerrors.BadRequest("NOT_TOOL_GATEWAY_ACCOUNT", "Account is not a ToolGateway Cell account")
	}
	if nonResidentialTestFlag {
		gRows, gErr := tx.QueryContext(ctx, `SELECT g.name, COALESCE(g.description, '')
			FROM groups g
			JOIN account_groups ag ON ag.group_id = g.id
			WHERE ag.account_id = $1 AND g.deleted_at IS NULL`, accountID)
		if gErr != nil {
			return nil, gErr
		}
		for gRows.Next() {
			var gName, gDesc string
			if scanErr := gRows.Scan(&gName, &gDesc); scanErr != nil {
				_ = gRows.Close()
				return nil, scanErr
			}
			if service.IsToolGatewayProductionGroup(gName, gDesc) {
				_ = gRows.Close()
				return nil, infraerrors.BadRequest("NON_RESIDENTIAL_TEST_IN_PROD_GROUP", "non-residential test login Cell cannot be admitted into a production group")
			}
		}
		if rowsErr := gRows.Err(); rowsErr != nil {
			_ = gRows.Close()
			return nil, rowsErr
		}
		_ = gRows.Close()
	}
	cellID = strings.TrimSpace(cellID)
	if cellID == "" {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing cell_id")
	}
	if strings.TrimSpace(baseURL) == "" {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing base_url")
	}
	if !hasPlainKey && !hasSealedCreds {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing valid Cell credentials")
	}
	if len(targetDigest) != 32 {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_DIGEST", "Unable to compute valid ToolGateway target digest")
	}

	var existingDigest []byte
	alreadyAdmitted := false
	err = tx.QueryRowContext(ctx, `SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = $1 FOR UPDATE`, accountID).Scan(&existingDigest)
	switch {
	case err == nil:
		alreadyAdmitted = bytes.Equal(existingDigest, targetDigest)
	case !errors.Is(err, sql.ErrNoRows):
		return nil, err
	}

	var confirmedAt time.Time
	err = tx.QueryRowContext(ctx, `INSERT INTO tool_gateway_cell_admissions(account_id, target_digest, confirmed_at)
		VALUES ($1, $2, now())
		ON CONFLICT (account_id) DO UPDATE
			SET target_digest = EXCLUDED.target_digest,
			    confirmed_at = now()
		RETURNING confirmed_at`, accountID, targetDigest).Scan(&confirmedAt)
	if err != nil {
		if isPGUniqueViolation(err) {
			return nil, infraerrors.Conflict("TOOL_GATEWAY_ADMISSION_CONFLICT", "Another ToolGateway account is already admitted for this target destination")
		}
		return nil, err
	}

	if err = enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &accountID, nil, buildSchedulerGroupPayload(groupIDs)); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	r.syncSchedulerAccountSnapshot(ctx, accountID)

	return &service.ToolGatewayAdmissionResult{
		AccountID:       accountID,
		CellID:          cellID,
		Admitted:        true,
		AlreadyAdmitted: alreadyAdmitted,
		ConfirmedAt:     confirmedAt.UTC().Format(time.RFC3339),
	}, nil
}
