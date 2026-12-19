package service

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type funcHTTPUpstream struct {
	HTTPUpstream
	fn func(req *http.Request) (*http.Response, error)
}

var _ HTTPUpstream = funcHTTPUpstream{}

func (u funcHTTPUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return u.fn(req)
}

type turnstileTestAccountRepo struct {
	AccountRepository
	accounts     []Account
	accountsByID map[int64]*Account
}

func (r *turnstileTestAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	if r.accountsByID != nil {
		if a, ok := r.accountsByID[id]; ok && a != nil {
			return a, nil
		}
	}
	return nil, ErrAccountNotFound
}

func (r *turnstileTestAccountRepo) GetByIDs(_ context.Context, ids []int64) ([]*Account, error) {
	out := make([]*Account, 0, len(ids))
	for _, id := range ids {
		if r.accountsByID != nil {
			if a, ok := r.accountsByID[id]; ok && a != nil {
				out = append(out, a)
			}
		}
	}
	return out, nil
}

func (r *turnstileTestAccountRepo) ListSchedulable(context.Context) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) ListSchedulableByGroupID(_ context.Context, _ int64) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) ListSchedulableByPlatform(_ context.Context, _ string) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) ListSchedulableByPlatforms(_ context.Context, _ []string) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, _ string) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) ListSchedulableByGroupIDAndPlatforms(_ context.Context, _ int64, _ []string) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *turnstileTestAccountRepo) SetTempUnschedulable(_ context.Context, _ int64, _ time.Time, _ string) error {
	return nil
}

func newServiceTestMemLedger(t *testing.T, group *Group, accounts ...*Account) *cellgateway.MemCellLedgerAdapter {
	t.Helper()
	ledger := cellgateway.NewMemCellLedgerAdapter()
	gid := int64(910)
	gName := "test-group"
	gDesc := ""
	gPlat := PlatformAnthropic
	if group != nil {
		if group.ID > 0 {
			gid = group.ID
		}
		if group.Name != "" {
			gName = group.Name
		}
		gDesc = group.Description
		if group.Platform != "" {
			gPlat = group.Platform
		}
	}
	ledger.PutGroup(cellgateway.MemGroup{
		ID:          gid,
		Name:        gName,
		Description: gDesc,
		Platform:    gPlat,
	})
	for _, acc := range accounts {
		if acc == nil {
			continue
		}
		if acc.ID <= 0 {
			acc.ID = 911
		}
		if acc.Platform == "" {
			acc.Platform = PlatformAnthropic
		}
		if acc.Type == "" {
			acc.Type = AccountTypeAPIKey
		}
		if acc.Status == "" {
			acc.Status = StatusActive
		}
		if len(acc.AccountGroups) == 0 && len(acc.GroupIDs) == 0 {
			acc.AccountGroups = []AccountGroup{{AccountID: acc.ID, GroupID: gid}}
		}
		ca := acc.toCellGatewayAccount()
		require.NotNil(t, ca)
		if len(ca.GroupIDs) == 0 {
			ca.GroupIDs = []int64{gid}
		}
		ledger.PutAccount(*ca)
		ledger.BindAccountGroups(ca.ID, ca.GroupIDs)
		if ca.IsToolGateway() && strings.TrimSpace(ca.ExtraString("cell_id")) != "" &&
			strings.TrimSpace(ca.Credential("base_url")) != "" &&
			(strings.TrimSpace(ca.Credential("api_key")) != "" || ca.Credential("cell_key_ciphertext") != "") {
			_, err := ledger.AdmitCell(context.Background(), ca.ID)
			require.NoError(t, err)
		}
	}
	return ledger
}

func wireServiceTestTurnstile(svc *GatewayService, ledger cellgateway.CellLedgerPort, accounts ...*Account) {
	if svc.cfg == nil {
		svc.cfg = &config.Config{}
	}
	if svc.concurrencyService == nil {
		svc.concurrencyService = NewConcurrencyService(boundCellConcurrencyStub{})
	}
	if svc.accountRepo == nil && svc.schedulerSnapshot == nil && len(accounts) > 0 {
		rows := make([]Account, 0, len(accounts))
		byID := make(map[int64]*Account, len(accounts))
		for _, a := range accounts {
			if a != nil {
				rows = append(rows, *a)
				byID[a.ID] = a
			}
		}
		svc.accountRepo = &turnstileTestAccountRepo{
			accounts:     rows,
			accountsByID: byID,
		}
	}
	svc.SetCellLedger(ledger)
	svc.SetCellGateway(cellgateway.New(svc.cfg, ledger, nil))
}

func runServiceTurnstile(
	ctx context.Context,
	svc *GatewayService,
	c *gin.Context,
	key *APIKey,
	body []byte,
	model string,
	stream bool,
	countOnly bool,
	maxSwitches int,
) (bool, *cellgateway.BillingReceipt, *Account, error) {
	gid := int64(910)
	if key != nil && key.GroupID != nil && *key.GroupID > 0 {
		gid = *key.GroupID
	}
	grp, _ := ctx.Value(ctxkey.Group).(*Group)
	if grp == nil {
		if key != nil && key.Group != nil {
			grp = key.Group
		} else {
			grp = &Group{ID: gid, Name: "test-group", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		}
		grpCopy := *grp
		grpCopy.Hydrated = true
		if grpCopy.Status == "" {
			grpCopy.Status = StatusActive
		}
		if grpCopy.Platform == "" {
			grpCopy.Platform = PlatformAnthropic
		}
		ctx = context.WithValue(ctx, ctxkey.Group, &grpCopy)
	}
	if key == nil {
		key = &APIKey{ID: 1, UserID: 1, GroupID: &gid, Group: grp}
	} else if key.GroupID == nil {
		cp := *key
		cp.GroupID = &gid
		if cp.Group == nil {
			cp.Group = grp
		}
		key = &cp
	}

	var reqHeader http.Header
	var reqPath, rawQuery string
	var forceQuery bool
	protoMajor := 1
	var respWriter http.ResponseWriter
	if c != nil {
		respWriter = c.Writer
		if c.Request != nil {
			reqHeader = c.Request.Header
			if c.Request.URL != nil {
				reqPath = c.Request.URL.Path
				rawQuery = c.Request.URL.RawQuery
				forceQuery = c.Request.URL.ForceQuery
			}
			if c.Request.ProtoMajor > 0 {
				protoMajor = c.Request.ProtoMajor
			}
			if len(body) == 0 && c.Request.Body != nil {
				body, _ = io.ReadAll(c.Request.Body)
			}
		}
	}
	if reqPath == "" {
		if countOnly {
			reqPath = "/v1/messages/count_tokens"
		} else {
			reqPath = "/v1/messages"
		}
	}
	var subpath string
	if !countOnly && strings.HasPrefix(reqPath, "/v1/messages/") && reqPath != "/v1/messages/count_tokens" {
		subpath = strings.TrimPrefix(reqPath, "/v1/messages")
	}

	var selected *Account
	hooks := svc.BuildCellSegmentHooks(c, key, CellSegmentCallbacks{}, &selected)
	handled, receipt, err := svc.CellGateway().HandleSegment(ctx, cellgateway.SegmentRequest{
		GroupID:            key.GroupID,
		UserID:             key.UserID,
		Path:               reqPath,
		Subpath:            subpath,
		RawQuery:           rawQuery,
		ForceQuery:         forceQuery,
		ProtoMajor:         protoMajor,
		Header:             reqHeader,
		Body:               body,
		Model:              model,
		Stream:             stream,
		CountOnly:          countOnly,
		MaxAccountSwitches: maxSwitches,
		Response:           respWriter,
		Hooks:              hooks,
	})
	return handled, receipt, selected, err
}
