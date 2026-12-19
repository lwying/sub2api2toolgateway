//go:build unit

package cellgateway

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCellGatewayCleanLayering(t *testing.T) {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	fset := token.NewFileSet()
	parsedFiles := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsedFiles++
		fileAST, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		require.NoError(t, err, "file=%s", name)
		for _, imp := range fileAST.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			firstSeg := path
			if slash := strings.IndexByte(path, '/'); slash >= 0 {
				firstSeg = path[:slash]
			}
			// Stdlib packages have no dot in the first path segment.
			if !strings.ContainsRune(firstSeg, '.') {
				continue
			}
			allowed := path == "github.com/Wei-Shaw/sub2api/internal/config" ||
				path == "github.com/Wei-Shaw/sub2api/internal/domain" ||
				strings.HasPrefix(path, "github.com/Wei-Shaw/sub2api/internal/pkg/")
			require.True(t, allowed, "forbidden import %q in internal/cellgateway/%s", path, name)
		}
	}
	require.Greater(t, parsedFiles, 0)
}
