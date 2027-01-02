package riverdrivertest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
)

func exerciseSchemaIntrospection[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (riverdriver.Driver[TTx], string),
	executorWithTx func(ctx context.Context, t *testing.T) (riverdriver.Executor, riverdriver.Driver[TTx]),
) {
	t.Helper()

	type testBundle struct {
		driver riverdriver.Driver[TTx]
	}

	setup := func(ctx context.Context, t *testing.T) (riverdriver.Executor, *testBundle) {
		t.Helper()

		exec, driver := executorWithTx(ctx, t)

		return exec, &testBundle{
			driver: driver,
		}
	}

	t.Run("ColumnExists", func(t *testing.T) {
		t.Parallel()

		exec, _ := setup(ctx, t)

		exists, err := exec.ColumnExists(ctx, &riverdriver.ColumnExistsParams{
			Column: "line",
			Table:  "river_migration",
		})
		require.NoError(t, err)
		require.True(t, exists)

		exists, err = exec.ColumnExists(ctx, &riverdriver.ColumnExistsParams{
			Column: "does_not_exist",
			Table:  "river_migration",
		})
		require.NoError(t, err)
		require.False(t, exists)

		exists, err = exec.ColumnExists(ctx, &riverdriver.ColumnExistsParams{
			Column: "line",
			Table:  "does_not_exist",
		})
		require.NoError(t, err)
		require.False(t, exists)

		// A different schema on main, but before the `line` column was added to
		// migrations.
		driver2, schemaVersion2 := driverWithSchema(ctx, t, &riverdbtest.TestSchemaOpts{
			LineTargetVersions: map[string]int{
				riverdriver.MigrationLineMain: 2,
			},
		})

		exists, err = driver2.GetExecutor().ColumnExists(ctx, &riverdriver.ColumnExistsParams{
			Column: "line",
			Schema: schemaVersion2,
			Table:  "river_migration",
		})
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("IndexDropIfExists", func(t *testing.T) {
		t.Parallel()

		t.Run("DropsIndex", func(t *testing.T) {
			t.Parallel()

			// Postgres runs the drop with `CONCURRENTLY` so this must use a full
			// schema rather than a transaction block.
			driver, schema := driverWithSchema(ctx, t, nil)

			// Oddly, when creating indexes on SQLite the schema must go before
			// the index name, but on Postgres it should go before the table.
			// The schema is empty for SQLite anyway since we're operating in
			// isolation in a particular database file.
			if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				require.NoError(t, driver.GetExecutor().Exec(ctx, "CREATE INDEX river_job_index_drop_if_exists ON river_job (id)"))
			} else {
				require.NoError(t, driver.GetExecutor().Exec(ctx, fmt.Sprintf("CREATE INDEX river_job_index_drop_if_exists ON %s.river_job (id)", schema)))
			}

			err := driver.GetExecutor().IndexDropIfExists(ctx, &riverdriver.IndexDropIfExistsParams{
				Index:  "river_job_index_drop_if_exists",
				Schema: schema,
			})
			require.NoError(t, err)
		})

		t.Run("IndexThatDoesNotExistIgnore", func(t *testing.T) {
			t.Parallel()

			// Postgres runs the drop with `CONCURRENTLY` so this must use a full
			// schema rather than a transaction block.
			driver, schema := driverWithSchema(ctx, t, nil)

			err := driver.GetExecutor().IndexDropIfExists(ctx, &riverdriver.IndexDropIfExistsParams{
				Index:  "does_not_exist",
				Schema: schema,
			})
			require.NoError(t, err)
		})
	})

	t.Run("IndexExists", func(t *testing.T) {
		t.Parallel()

		t.Run("ReturnsTrueIfIndexExists", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			exists, err := exec.IndexExists(ctx, &riverdriver.IndexExistsParams{
				Index: "river_job_prioritized_fetching_index",
			})
			require.NoError(t, err)
			require.True(t, exists)
		})

		t.Run("ReturnsFalseIfIndexDoesNotExistInAlternateSchema", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			exists, err := exec.IndexExists(ctx, &riverdriver.IndexExistsParams{
				Index:  "river_job_prioritized_fetching_index",
				Schema: "custom_schema",
			})
			if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				requireMissingRelation(t, err, "custom_schema", "sqlite_master")
			} else {
				require.NoError(t, err)
				require.False(t, exists)
			}
		})

		t.Run("ReturnsFalseIfIndexDoesNotExist", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			exists, err := exec.IndexExists(ctx, &riverdriver.IndexExistsParams{
				Index: "river_job_prioritized_fetching_index_with_extra_suffix_123",
			})
			require.NoError(t, err)
			require.False(t, exists)
		})
	})

	t.Run("IndexReindex", func(t *testing.T) {
		t.Parallel()

		// Postgres runs the reindex with `CONCURRENTLY` so this must use a full
		// schema rather than a transaction block.
		driver, schema := driverWithSchema(ctx, t, nil)

		err := driver.GetExecutor().IndexReindex(ctx, &riverdriver.IndexReindexParams{
			Index:  "river_job_kind",
			Schema: schema,
		})
		require.NoError(t, err)
	})

	t.Run("IndexReindexArtifacts", func(t *testing.T) {
		t.Parallel()

		driver, schema := driverWithSchema(ctx, t, nil)
		exec := driver.GetExecutor()

		baseIndexName := "river_job_reindex_artifacts_index"
		artifactNames := []string{
			baseIndexName + "_ccnew",
			baseIndexName + "_ccnew1",
			baseIndexName + "_ccnew31",
			baseIndexName + "_ccold",
			baseIndexName + "_ccold2",
		}
		nonArtifactNames := []string{
			baseIndexName + "_ccnewa",
			baseIndexName + "_ccnew_1",
			baseIndexName + "_ccoldx",
			baseIndexName + "_ccold_2",
			baseIndexName + "x_ccnew1",
		}

		indexNames := make([]string, 0, len(artifactNames)+len(nonArtifactNames))
		indexNames = append(indexNames, artifactNames...)
		indexNames = append(indexNames, nonArtifactNames...)
		for _, indexName := range indexNames {
			require.NoError(t, exec.IndexDropIfExists(ctx, &riverdriver.IndexDropIfExistsParams{Index: indexName, Schema: schema}))
		}
		t.Cleanup(func() {
			for _, indexName := range indexNames {
				require.NoError(t, exec.IndexDropIfExists(ctx, &riverdriver.IndexDropIfExistsParams{Index: indexName, Schema: schema}))
			}
		})

		for _, indexName := range indexNames {
			if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				require.NoError(t, exec.Exec(ctx, fmt.Sprintf("CREATE INDEX %s ON river_job (id)", indexName)))
			} else {
				require.NoError(t, exec.Exec(ctx, fmt.Sprintf("CREATE INDEX %s ON %s.river_job (id)", indexName, schema)))
			}
		}

		reindexArtifactNames, err := exec.IndexReindexArtifacts(ctx, &riverdriver.IndexReindexArtifactsParams{
			Index:  baseIndexName,
			Schema: schema,
		})
		require.NoError(t, err)

		if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			require.Empty(t, reindexArtifactNames)
		} else {
			require.Equal(t, artifactNames, reindexArtifactNames)
		}
	})

	t.Run("IndexReindexEndsBeforeReturningWhenCancelled", func(t *testing.T) {
		t.Parallel()

		driver, schema := driverWithSchema(ctx, t, &riverdbtest.TestSchemaOpts{DisableReuse: true})
		if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite rebuilds an index in place, and leaves nothing behind")
		}
		exec := driver.GetExecutor()

		// The rebuild creates its new index, and then waits for this transaction.
		tx, err := exec.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		require.NoError(t, tx.Exec(ctx, fmt.Sprintf("LOCK TABLE %s.river_job IN ROW EXCLUSIVE MODE", schema)))

		reindexCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		reindexErr := make(chan error, 1)
		go func() {
			reindexErr <- exec.IndexReindex(reindexCtx, &riverdriver.IndexReindexParams{Index: "river_job_kind", Schema: schema})
		}()
		require.Eventually(t, func() bool {
			artifactNames, err := exec.IndexReindexArtifacts(ctx, &riverdriver.IndexReindexArtifactsParams{Index: "river_job_kind", Schema: schema})
			return err == nil && len(artifactNames) > 0
		}, riversharedtest.WaitTimeout(), 10*time.Millisecond)

		cancel()
		require.Error(t, riversharedtest.WaitOrTimeout(t, reindexErr))

		var running bool
		require.NoError(t, exec.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE state = 'active' AND query LIKE $1)", "REINDEX%"+schema+"%").Scan(&running))
		require.False(t, running)
	})

	t.Run("IndexesExist", func(t *testing.T) {
		t.Parallel()

		t.Run("ReturnsTrueIfIndexExistsInSchema", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			exists, err := exec.IndexesExist(ctx, &riverdriver.IndexesExistParams{
				IndexNames: []string{"river_job_kind", "river_job_prioritized_fetching_index", "special_index"},
				Schema:     "", // empty schema means current schema
			})
			require.NoError(t, err)

			require.True(t, exists["river_job_kind"])
			require.True(t, exists["river_job_prioritized_fetching_index"])
			require.False(t, exists["special_index"])
		})

		t.Run("ReturnsFalseIfIndexDoesNotExistInAlternateSchema", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			exists, err := exec.IndexesExist(ctx, &riverdriver.IndexesExistParams{
				IndexNames: []string{"river_job_kind", "river_job_prioritized_fetching_index"},
				Schema:     "custom_schema_that_does_not_exist",
			})
			if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				requireMissingRelation(t, err, "custom_schema_that_does_not_exist", "sqlite_master")
			} else {
				require.NoError(t, err)

				require.False(t, exists["river_job_kind"])
				require.False(t, exists["river_job_prioritized_fetching_index"])
			}
		})
	})

	t.Run("SchemaGetExpired", func(t *testing.T) {
		t.Parallel()

		t.Run("FiltersSchemasNotMatchingPrefix", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			schemas, err := exec.SchemaGetExpired(ctx, &riverdriver.SchemaGetExpiredParams{
				BeforeName: "zzz",
				Prefix:     "this_prefix_will_not_exist_",
			})
			require.NoError(t, err)
			require.Empty(t, schemas)
		})

		t.Run("ListsSchemasBelowMarker", func(t *testing.T) {
			t.Parallel()

			var (
				driver1, schema1 = driverWithSchema(ctx, t, nil)
				driver2, schema2 = driverWithSchema(ctx, t, nil)
			)

			// This isn't super great, but we need to a little more work to get
			// the real schema names for SQLite. SQLite schemas are normally
			// empty because they're actually separate databases and can't be
			// referenced with their fully qualified name. So instead, extract
			// the name of the current database via pragma and use it as schema.
			if driver1.DatabaseName() == riverdriver.DatabaseNameSQLite {
				getCurrentSchema := func(exec riverdriver.Executor) string {
					var databaseFile string
					require.NoError(t, exec.QueryRow(ctx, "SELECT file FROM pragma_database_list WHERE name = ?1", "main").Scan(&databaseFile))

					t.Logf("database file = %s", databaseFile)

					lastSlashIndex := strings.LastIndex(databaseFile, "/")
					require.NotEqual(t, -1, lastSlashIndex)

					schema, _, ok := strings.Cut(databaseFile[lastSlashIndex+1:], ".sqlite3")
					require.True(t, ok)
					return schema
				}

				schema1 = getCurrentSchema(driver1.GetExecutor())
				schema2 = getCurrentSchema(driver2.GetExecutor())
			}

			// Package name packagePrefix like `river_test_`.
			packagePrefix, _, ok := strings.Cut(schema1, time.Now().Format("_2006_"))
			require.True(t, ok)

			// With added year like `river_test_2006_`.
			packagePrefixWithYear := packagePrefix + "_2006_"

			schemas, err := driver1.GetExecutor().SchemaGetExpired(ctx, &riverdriver.SchemaGetExpiredParams{
				BeforeName: "zzz",
				Prefix:     time.Now().Format(packagePrefixWithYear),
			})
			require.NoError(t, err)

			// Using "zzz" as a cursor we expect to get both the schemas that
			// were created before it. However, because this test case may be
			// running in parallel with many others, there may be many other
			// test schemas that exist concurrently, so we use Contains instead
			// of comparing against a specific list. It'd be nice to use one of
			// the test schemas as a cursor, but this isn't possible because
			// schemas may be reused non-determnistically, so while generally
			// schema1 < schema2, it may be that schema1 > schema2.
			require.Contains(t, schemas, schema1)
			require.Contains(t, schemas, schema2)

			// Fetch for a year ago which returns nothing.
			schemas, err = driver1.GetExecutor().SchemaGetExpired(ctx, &riverdriver.SchemaGetExpiredParams{
				BeforeName: "zzz",
				Prefix:     time.Now().Add(-365 * 24 * time.Hour).Format(packagePrefixWithYear),
			})
			require.NoError(t, err)
			require.Empty(t, schemas)
		})
	})

	t.Run("TableExists", func(t *testing.T) {
		t.Parallel()

		exec, _ := setup(ctx, t)

		exists, err := exec.TableExists(ctx, &riverdriver.TableExistsParams{
			Table: "river_migration",
		})
		require.NoError(t, err)
		require.True(t, exists)

		exists, err = exec.TableExists(ctx, &riverdriver.TableExistsParams{
			Table: "does_not_exist",
		})
		require.NoError(t, err)
		require.False(t, exists)

		driver2, schema2 := driverWithSchema(ctx, t, &riverdbtest.TestSchemaOpts{
			Lines: []string{},
		})

		exists, err = driver2.GetExecutor().TableExists(ctx, &riverdriver.TableExistsParams{
			Schema: schema2,
			Table:  "river_migration",
		})
		require.NoError(t, err)
		require.False(t, exists)
	})
}
