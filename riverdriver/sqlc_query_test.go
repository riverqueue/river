package riverdriver

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Comments with a purpose at runtime: sqlctemplate's tags and the markers sqlc
// replaces to expand `sqlc.slice`.
var sqlcQueryMarkerRE = regexp.MustCompile(`/\* TEMPLATE(_BEGIN|_END)?\b[^*]*\*/|/\*SLICE:\w+\*/`)

// Checks that notes for developers aren't part of the SQL that's sent to the
// database. See the notes on SQL comments in `docs/agents/go.md`.
func TestSQLCQueries(t *testing.T) {
	t.Parallel()

	requireNoStrayText := func(t *testing.T, sql string) {
		t.Helper()

		sql = sqlcQueryMarkerRE.ReplaceAllString(sql, "")
		require.NotContains(t, sql, "--", "query contains a comment")
		require.NotContains(t, sql, "/*", "query contains a comment")
		require.NotContains(t, sql, ";", "query contains a semicolon")
		require.False(t, strings.HasPrefix(strings.TrimLeft(sql, " \t"), "\n"), "query starts with a blank line")
	}

	dirs, err := filepath.Glob("*/internal/dbsqlc")
	require.NoError(t, err)
	require.NotEmpty(t, dirs)

	for _, dir := range dirs {
		t.Run(filepath.Dir(filepath.Dir(dir)), func(t *testing.T) {
			t.Parallel()

			paths, err := filepath.Glob(filepath.Join(dir, "*.sql.go"))
			require.NoError(t, err)

			var numQueries int
			for _, path := range paths {
				file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
				require.NoError(t, err)

				ast.Inspect(file, func(node ast.Node) bool {
					spec, isValueSpec := node.(*ast.ValueSpec)
					if !isValueSpec || len(spec.Values) != 1 {
						return true
					}

					// Every query starts with a line containing its name.
					header, sql, _ := strings.Cut(stringConstant(t, spec.Values[0]), "\n")
					if !strings.HasPrefix(header, "-- name: ") {
						return true
					}

					numQueries++
					t.Run(spec.Names[0].Name, func(t *testing.T) {
						t.Parallel()

						requireNoStrayText(t, sql)
					})
					return true
				})
			}
			require.NotZero(t, numQueries)
		})
	}

	// SQL that's embedded in a driver, then inserted into a query.
	t.Run("EmbeddedSQL", func(t *testing.T) {
		t.Parallel()

		paths, err := filepath.Glob("*/*.sql")
		require.NoError(t, err)
		require.NotEmpty(t, paths)

		for _, path := range paths {
			sql, err := os.ReadFile(path)
			require.NoError(t, err)
			requireNoStrayText(t, string(sql))
		}
	})
}

// Returns the value of a string constant. sqlc splits a query that contains
// backticks into multiple literals that are added together.
func stringConstant(t *testing.T, expr ast.Expr) string {
	t.Helper()

	switch expr := expr.(type) {
	case *ast.BasicLit:
		if expr.Kind == token.STRING {
			value, err := strconv.Unquote(expr.Value)
			require.NoError(t, err)
			return value
		}
	case *ast.BinaryExpr:
		return stringConstant(t, expr.X) + stringConstant(t, expr.Y)
	}
	return ""
}
