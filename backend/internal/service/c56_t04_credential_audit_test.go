//go:build unit

package service

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestC56T04_AuditAllPlaintextAPIKeyCredentialReads enforces a closed allowlist
// of every non-test GetCredential("api_key") call across backend/internal.
// Sealed ToolGateway accounts persist only cell_key_ciphertext + cell_target_digest;
// any new raw GetCredential("api_key") read must be explicitly audited to prove
// it is unreachable for sealed ToolGateway accounts or handles sealed credentials.
func TestC56T04_AuditAllPlaintextAPIKeyCredentialReads(t *testing.T) {
	internalRoot, err := filepath.Abs("..")
	require.NoError(t, err)

	// Allowlist keyed by "<rel-slash-path>::<enclosing-func>" -> count of audited calls.
	auditedSites := map[string]struct {
		count  int
		reason string
	}{
		"service/account.go::(*Account).GetTypeSafeAPIKey":                                                            {1, "guarded by a.IsTypeSafe()"},
		"service/account.go::(*Account).GetCNAPIKey":                                                                  {1, "guarded by a.IsMultiProtocolAPIKey()"},
		"service/account.go::(*Account).GetOpenAIApiKey":                                                              {1, "guarded by a.IsOpenAIApiKey()"},
		"service/account.go::(*Account).GetOpenAIProtocolAPIKey":                                                      {1, "guarded by a.IsMultiProtocolAPIKey()"},
		"service/account_test_service.go::(*AccountTestService).testClaudeAccountConnection":                          {1, "ToolGateway routes to testToolGatewayAccountConnection before this"},
		"service/account_test_service.go::redactCellTestError":                                                        {1, "optional plaintext scrubbing alongside cell_key_ciphertext"},
		"service/account_test_service.go::(*AccountTestService).testBedrockAccountConnection":                         {1, "guarded by account.IsBedrock()"},
		"service/account_test_service.go::(*AccountTestService).grokTestAccessToken":                                  {1, "Grok platform only"},
		"service/account_test_service.go::(*AccountTestService).buildGeminiAPIKeyRequest":                             {1, "Gemini platform only"},
		"service/antigravity_gateway_upstream.go::(*AntigravityGatewayService).ForwardUpstream":                       {1, "Antigravity platform only"},
		"service/antigravity_token_provider.go::(*AntigravityTokenProvider).GetAccessToken":                           {1, "Antigravity platform only"},
		"service/batch_image_provider.go::batchImageProviderAPIKey":                                                   {1, "batch image provider only"},
		"service/cell_session_router.go::cellTarget":                                                                  {2, "explicitly checks cell_key_ciphertext sealed branch before plaintext fallback"},
		"service/gateway_bedrock.go::(*GatewayService).forwardBedrock":                                                {1, "Bedrock account type only"},
		"service/gateway_service.go::(*GatewayService).GetAccessToken":                                                {1, "ToolGateway dispatches via handleCellMessagesSegment/Turnstile before GetAccessToken"},
		"service/gemini_cached_content.go::IsGeminiExplicitCacheAccount":                                              {1, "Gemini platform only"},
		"service/gemini_cached_content.go::(*GeminiCachedContentService).doUpstream":                                  {1, "Gemini platform only"},
		"service/gemini_chat_completions_compat_service.go::(*GeminiMessagesCompatService).buildGeminiChatCompletionsUpstreamRequestFunc": {1, "Gemini platform only"},
		"service/gemini_interactions_service.go::(*GeminiMessagesCompatService).ForwardInteractions":                  {1, "Gemini platform only"},
		"service/gemini_messages_compat_service.go::(*GeminiMessagesCompatService).Forward":                           {1, "Gemini platform only"},
		"service/gemini_messages_compat_service.go::(*GeminiMessagesCompatService).ForwardNative":                     {1, "Gemini platform only"},
		"service/gemini_models_endpoints.go::modelsEndpointAccountRank":                                               {1, "Gemini platform only"},
		"service/gemini_models_endpoints.go::(*GeminiMessagesCompatService).forwardGeminiModelsGET":                   {1, "Gemini platform only"},
		"service/openai_gateway_service.go::(*OpenAIGatewayService).GetAccessToken":                                   {1, "OpenAI platform only"},
		"service/seedance.go::(*OpenAIGatewayService).ForwardSeedance":                                                {1, "Seedance platform only"},
		"service/tool_gateway.go::(*Account).cellOrigin":                                                              {1, "explicitly checks api_key == '' && cell_key_ciphertext == ''"},
		"service/upstream_billing_probe.go::(*UpstreamBillingProbeService).fetchBilling":                              {1, "C56-T04: guarded by account.IsToolGateway() -> errBillingUnsupported before api_key read"},
		"service/upstream_models.go::(*AccountTestService).buildGrokUpstreamModelsRequest":                            {1, "Grok platform only"},
		"service/upstream_models.go::(*AccountTestService).buildAnthropicUpstreamModelsRequest":                       {1, "C56-T04: ToolGateway routes to buildToolGatewayUpstreamModelsRequest before this"},
		"service/upstream_models.go::(*AccountTestService).buildAntigravityAPIKeyModelsRequest":                       {1, "Antigravity platform only"},
		"service/upstream_models.go::(*AccountTestService).buildGeminiUpstreamModelsRequest":                          {1, "Gemini platform only"},
		"service/vertex_service_account.go::setVertexGeminiAuth":                                                      {1, "Vertex/Gemini platform only"},
	}

	fset := token.NewFileSet()
	foundCounts := make(map[string]int)
	var locations []string

	err = filepath.WalkDir(internalRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		rel, relErr := filepath.Rel(internalRoot, path)
		if relErr != nil {
			return relErr
		}
		relSlash := filepath.ToSlash(rel)
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			return parseErr
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			fnName := formatFuncDeclName(fn)
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) != 1 {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "GetCredential" {
					return true
				}
				lit, ok := call.Args[0].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING || lit.Value != `"api_key"` {
					return true
				}
				key := relSlash + "::" + fnName
				foundCounts[key]++
				pos := fset.Position(call.Pos())
				locations = append(locations, fmt.Sprintf("%s:%d (%s)", relSlash, pos.Line, fnName))
				return true
			})
		}
		return nil
	})
	require.NoError(t, err)
	sort.Strings(locations)

	// Verify every discovered call site is in the audited allowlist with matching count,
	// and flag any un-audited new call site.
	for key, count := range foundCounts {
		entry, ok := auditedSites[key]
		require.True(t, ok, "un-audited GetCredential(\"api_key\") site discovered: %s (count=%d). Verify sealed ToolGateway accounts cannot hit it and update audit allowlist.", key, count)
		require.Equal(t, entry.count, count, "GetCredential(\"api_key\") call count changed at %s (%s)", key, entry.reason)
	}
	for key := range auditedSites {
		_, exists := foundCounts[key]
		require.True(t, exists, "stale audited site %s no longer present; update allowlist", key)
	}

	// Behavioral spot-check for the two newly guarded C56-T04 service sites:
	// 1. UpstreamBillingProbeService.fetchBilling must short-circuit ToolGateway to errBillingUnsupported before reading api_key.
	sealed := &Account{
		ID:       999,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"base_url":            "https://node.internal:8443",
			"cell_key_ciphertext": "sealed-blob",
			"cell_target_digest":  strings.Repeat("a", 64),
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-audit-1",
		},
	}
	probeSvc := NewUpstreamBillingProbeService(nil, nil, nil)
	_, probeErr := probeSvc.fetchBilling(t.Context(), sealed, false, probeSvc.currentTime())
	require.ErrorIs(t, probeErr, errBillingUnsupported, "sealed ToolGateway account must short-circuit fetchBilling to errBillingUnsupported before GetCredential(\"api_key\")")
	require.False(t, isUpstreamBillingProbeAccount(sealed), "sealed ToolGateway account must not be eligible for upstream billing probe")
}

func formatFuncDeclName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	switch t := recv.(type) {
	case *ast.StarExpr:
		if ident, ok := t.X.(*ast.Ident); ok {
			return fmt.Sprintf("(*%s).%s", ident.Name, fn.Name.Name)
		}
	case *ast.Ident:
		return fmt.Sprintf("(%s).%s", t.Name, fn.Name.Name)
	}
	return fn.Name.Name
}
