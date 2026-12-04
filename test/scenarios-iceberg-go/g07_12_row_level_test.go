package scenarios

// G07-G12: row-level changes. iceberg-go and Spark take turns deleting,
// updating and merging the same tables; both must see the same rows.

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
	"github.com/apache/iceberg-go/table/maintenance"
)

var morProps = []string{
	"write.delete.mode", "merge-on-read",
	"write.update.mode", "merge-on-read",
	"write.merge.mode", "merge-on-read",
}

func idName() *iceberg.Schema {
	return schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "v", iceberg.PrimitiveTypes.String, false),
	)
}

func idRows(from, to int, label string) [][]any {
	var rows [][]any
	for i := from; i <= to; i++ {
		rows = append(rows, []any{i, fmt.Sprintf("%s%d", label, i)})
	}
	return rows
}

func batches(t testing.TB, sc *iceberg.Schema,
	rows [][]any) iter.Seq2[arrow.RecordBatch, error] {
	at := arrowTable(t, sc, rows)
	return func(yield func(arrow.RecordBatch, error) bool) {
		defer at.Release()
		reader := array.NewTableReader(at, 1024)
		defer reader.Release()
		for reader.Next() {
			rec := reader.RecordBatch()
			rec.Retain()
			if !yield(rec, nil) {
				return
			}
		}
	}
}

func idIn(ids ...int64) iceberg.BooleanExpression {
	return iceberg.IsIn(iceberg.Reference("id"), ids...)
}

// G07 (cases 151, 21): copy-on-write and merge-on-read deletes cross
// engines in both directions.
func TestG07CopyOnWriteAndMergeOnRead(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	cow := l.create("cow", idName(), catalog.WithProperties(props(
		"format-version", "2", "write.delete.mode", "copy-on-write")))
	cow = l.appendRows(cow, idRows(1, 5, "a"), nil)
	cow = l.appendRows(cow, idRows(6, 10, "b"), nil)
	cow = ok[*table.Table](t)(cow.Delete(l.ctx, idIn(2, 7), nil))
	if n := one(l.spark("SELECT count(*) FROM db.cow.delete_files")); n != "0" {
		t.Errorf("copy-on-write delete wrote %s delete files", n)
	}
	want := l.rows(cow)
	equalRows(t, "Spark reads Go's COW delete",
		l.sparkRows("SELECT * FROM cow"), want)

	mor := l.create("mor", idName(), catalog.WithProperties(props(
		append([]string{"format-version", "2"}, morProps...)...)))
	mor = l.appendRows(mor, idRows(1, 10, "a"), nil)
	mor = ok[*table.Table](t)(mor.Delete(l.ctx, idIn(2, 3), nil))
	content := l.sparkRows("SELECT content FROM db.mor.delete_files")
	equalRows(t, "Go merge-on-read delete writes position deletes",
		content, []string{"1"})
	l.spark("UPDATE mor SET v = 'spark' WHERE id = 4")
	l.spark("DELETE FROM mor WHERE id = 5")
	l.spark("MERGE INTO mor t USING (SELECT 6L AS id, 'merged' AS v UNION " +
		"ALL SELECT 11L, 'new') s ON t.id = s.id WHEN MATCHED THEN UPDATE " +
		"SET v = s.v WHEN NOT MATCHED THEN INSERT *")
	want = []string{"1|a1", "10|a10", "11|new", "4|spark", "6|merged",
		"7|a7", "8|a8", "9|a9"}
	equalRows(t, "Spark after mixed deletes", l.sparkRows(
		"SELECT * FROM mor"), want)
	equalRows(t, "Go after mixed deletes", l.rows(l.load("mor")), want)
	// One more Go delete on top of Spark's delete files.
	mor = ok[*table.Table](t)(l.load("mor").Delete(l.ctx, idIn(4, 11), nil))
	want = []string{"1|a1", "10|a10", "6|merged", "7|a7", "8|a8", "9|a9"}
	equalRows(t, "Spark after Go deletes over Spark deletes",
		l.sparkRows("SELECT * FROM mor"), want)
}

// G08 (cases 153, 217, 219, 255): iceberg-go equality deletes, NULL keys,
// a rename in between, and a full erasure until no byte remains.
func TestG08EqualityDeletesAndErasure(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	victim := "erase.me@example.com"
	tbl := l.create("users", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "email", iceberg.PrimitiveTypes.String, false),
		field(3, "region", iceberg.PrimitiveTypes.String, false),
	), catalog.WithProperties(props("format-version", "2",
		"write.parquet.compression-codec", "uncompressed",
		"write.metadata.metrics.default", "full")))
	tbl = l.appendRows(tbl, [][]any{
		{1, victim, "eu"}, {2, "keep@example.com", "eu"},
		{3, nil, "us"}, {4, victim, "us"}, {5, "other@example.com", "us"},
	}, nil)
	keys := ok[*iceberg.Schema](t)(tbl.Schema().Select(true, "email"))
	tx := tbl.NewTransaction()
	must(t, tx.CommitEqualityDeletes(l.ctx, []int{2},
		batches(t, keys, [][]any{{victim}, {nil}}), nil))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	want := []string{"2|keep@example.com|eu", "5|other@example.com|us"}
	equalRows(t, "Spark applies Go equality deletes (NULL matches NULL)",
		l.sparkRows("SELECT * FROM users"), want)
	equalRows(t, "Go applies its own equality deletes", l.rows(tbl), want)

	// The delete binds to field 2, not to the name.
	l.spark("ALTER TABLE users RENAME COLUMN email TO mail")
	l.spark("INSERT INTO users VALUES (6, '" + victim + "', 'eu')")
	want = append(want, "6|"+victim+"|eu")
	sort.Strings(want)
	equalRows(t, "a later insert is not deleted, after a rename",
		l.rows(l.load("users")), want)
	equalRows(t, "Spark agrees", l.sparkRows("SELECT * FROM users"), want)

	// Erase for real: delete the new row, compact, drop dangling deletes,
	// expire history and remove orphans. No byte of the email may remain.
	tbl = ok[*table.Table](t)(l.load("users").Delete(l.ctx,
		iceberg.EqualTo(iceberg.Reference("mail"), victim), nil))
	cfg := compaction.DefaultConfig()
	cfg.RewriteAll = true
	plan := ok[compaction.Plan](t)(compaction.Analyze(l.ctx, tbl, cfg))
	var groups []table.CompactionTaskGroup
	for _, g := range plan.Groups {
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey: g.PartitionKey, Tasks: g.Tasks,
			TotalSizeBytes: g.TotalSizeBytes,
		})
	}
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{}))
	tbl = l.load("users")
	ok[*table.RemoveDanglingDeleteFilesResult](t)(
		tbl.RemoveDanglingDeleteFiles(l.ctx))
	tbl = l.load("users")
	tx = tbl.NewTransaction()
	must(t, tx.ExpireSnapshots(l.ctx, table.WithOlderThan(0),
		table.WithRetainLast(1)))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	ok[maintenance.OrphanCleanupResult](t)(maintenance.DeleteOrphanFiles(
		l.ctx, tbl, maintenance.WithCleanupFilesOlderThan(0)))
	equalRows(t, "rows survive the erasure", l.sparkRows(
		"SELECT * FROM users"), []string{"2|keep@example.com|eu",
		"5|other@example.com|us"})
	if hits := filesContaining(t, l.warehouse, victim); len(hits) > 0 {
		t.Errorf("the erased email is still on disk in %q", hits)
	}
	if n := one(l.spark("SELECT count(*) FROM db.users.snapshots")); n != "1" {
		t.Errorf("expiry kept %s snapshots", n)
	}
}

func filesContaining(t testing.TB, dir, needle string) []string {
	t.Helper()
	var hits []string
	must(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry,
		err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(raw, []byte(needle)) {
			hits = append(hits, strings.TrimPrefix(path, dir))
		}
		return nil
	}))
	return hits
}

// G09 (case 218): v3 deletion vectors from both engines on one file.
func TestG09DeletionVectorsFromBothEngines(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("dv", idName(), catalog.WithProperties(props(
		append([]string{"format-version", "3"}, morProps...)...)))
	l.appendRows(tbl, idRows(1, 20, "r"), nil)
	l.spark("DELETE FROM dv WHERE id IN (1, 2)")
	equalRows(t, "Go reads Spark's deletion vector",
		l.rows(l.load("dv"), table.WithSelectedFields("id"),
			table.WithRowFilter(iceberg.LessThan(iceberg.Reference("id"),
				int64(5)))), []string{"3", "4"})

	ok[*table.Table](t)(l.load("dv").Delete(l.ctx, idIn(3), nil))
	perFile := l.sparkRows("SELECT referenced_data_file, count(*) FROM " +
		"db.dv.delete_files GROUP BY referenced_data_file")
	for _, line := range perFile {
		if !strings.HasSuffix(line, "|1") {
			t.Errorf("more than one deletion vector for a data file: %s",
				line)
		}
	}
	if n := one(l.spark("SELECT count(*) FROM db.dv.delete_files WHERE " +
		"file_format = 'PUFFIN'")); n != "1" {
		t.Errorf("%s live puffin deletion vectors, want 1", n)
	}
	l.spark("DELETE FROM dv WHERE id = 4")
	ids := l.rows(l.load("dv"), table.WithSelectedFields("id"))
	if len(ids) != 16 || slices.Contains(ids, "3") || slices.Contains(ids,
		"4") {
		t.Fatalf("Go reads %q after three rounds of DVs", ids)
	}
	equalRows(t, "Spark agrees", l.sparkRows("SELECT id FROM dv"), ids)
}

// G10 (cases 154, 257): a delete that covers whole partitions drops files
// without writing deletes, and dangling deletes are cleaned up.
func TestG10PartitionDeletesAndDanglingDeletes(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "region", iceberg.PrimitiveTypes.String, false),
	)
	spec := iceberg.NewPartitionSpec(pf(2, 1000, "region",
		iceberg.IdentityTransform{}))
	tbl := l.create("sales", sc, catalog.WithPartitionSpec(&spec),
		catalog.WithProperties(props(append([]string{"format-version",
			"2"}, morProps...)...)))
	for i := 0; i < 3; i++ {
		tbl = l.appendRows(tbl, [][]any{{i*10 + 1, "eu"}, {i*10 + 2, "us"},
			{i*10 + 3, "apac"}}, nil)
	}
	tbl = ok[*table.Table](t)(tbl.Delete(l.ctx, iceberg.EqualTo(
		iceberg.Reference("region"), "eu"), nil))
	summary := tbl.CurrentSnapshot().Summary
	// Like Java's DeleteFiles: whole partitions go without delete files.
	if n := one(l.spark("SELECT count(*) FROM db.sales.delete_files")); n !=
		"0" || summary.Properties["deleted-data-files"] != "3" {
		t.Errorf("%s delete files written, summary %v", n,
			summary.Properties)
	}
	equalRows(t, "eu is gone", l.sparkRows("SELECT DISTINCT region FROM "+
		"sales"), []string{"apac", "us"})

	// Spark writes position deletes in us; compacting us leaves them
	// dangling, and iceberg-go removes them.
	l.spark("DELETE FROM sales WHERE id = 2")
	tbl = l.load("sales")
	cfg := compaction.DefaultConfig()
	cfg.RewriteAll = true
	plan := ok[compaction.Plan](t)(compaction.Analyze(l.ctx, tbl, cfg))
	var groups []table.CompactionTaskGroup
	for _, g := range plan.Groups {
		if strings.Contains(g.PartitionKey, "us") {
			groups = append(groups, table.CompactionTaskGroup{
				PartitionKey: g.PartitionKey, Tasks: g.Tasks,
				TotalSizeBytes: g.TotalSizeBytes})
		}
	}
	if len(groups) == 0 {
		t.Fatalf("no us group in %d groups", len(plan.Groups))
	}
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{}))
	result := ok[*table.RemoveDanglingDeleteFilesResult](t)(
		l.load("sales").RemoveDanglingDeleteFiles(l.ctx))
	left := l.sparkRows("SELECT partition FROM db.sales.delete_files")
	for _, p := range left {
		if strings.Contains(p, "us") {
			t.Errorf("dangling us delete survived (%d removed): %q",
				result.RemovedDeleteFiles, left)
		}
	}
	equalRows(t, "rows unchanged by maintenance",
		l.sparkRows("SELECT id FROM sales"),
		[]string{"3", "12", "13", "22", "23"})
}

// G11 (cases 152, 211-213): racing writers must never lose an update.
func TestG11RacingWritersLoseNothing(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	counter := l.create("counter", idName(), catalog.WithProperties(props(
		"format-version", "2", "write.delete.mode", "copy-on-write")))
	l.appendRows(counter, [][]any{{1, "0"}}, nil)

	// Eight workers read-modify-write one row with retries.
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cat := l.client()
			for attempt := 0; attempt < 40; attempt++ {
				tbl, err := cat.LoadTable(l.ctx, l.id("counter"))
				if err != nil {
					errs <- err
					return
				}
				at, err := tbl.Scan().ToArrowTable(l.ctx)
				if err != nil {
					errs <- err
					return
				}
				rows := arrowRows(t, at, true)
				at.Release()
				value, _ := strconv.Atoi(strings.Split(rows[0], "|")[1])
				next := arrowTable(t, tbl.Schema(), [][]any{{1,
					strconv.Itoa(value + 1)}})
				_, err = tbl.OverwriteTable(l.ctx, next, 10, nil,
					table.WithOverwriteFilter(iceberg.EqualTo(
						iceberg.Reference("id"), int64(1))))
				next.Release()
				if err == nil {
					return
				}
				if !retriable(err) {
					errs <- err
					return
				}
				time.Sleep(time.Duration(attempt*7) * time.Millisecond)
			}
			errs <- errors.New("gave up after 40 attempts")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("worker: %v", err)
	}
	// No increment may be lost: a stale overwrite has to be refused.
	equalRows(t, "counter after 8 increments", l.sparkRows(
		"SELECT * FROM counter"), []string{"1|" + strconv.Itoa(workers)})

	// A stale copy-on-write delete must not undo Spark's update.
	race := l.create("race", idName(), catalog.WithProperties(props(
		"format-version", "2", "write.delete.mode", "copy-on-write",
		"write.update.mode", "copy-on-write")))
	stale := l.appendRows(race, idRows(1, 10, "v"), nil)
	l.spark("UPDATE race SET v = 'spark' WHERE id = 5")
	_, err := stale.Delete(l.ctx, idIn(6), nil)
	final := l.sparkRows("SELECT * FROM race WHERE id IN (5, 6)")
	if err == nil {
		equalRows(t, "stale Go delete merged with Spark's update", final,
			[]string{"5|spark"})
	} else if !retriable(err) {
		t.Fatalf("stale delete failed oddly: %v", err)
	}
	equalRows(t, "Spark's update survives the stale delete", l.sparkRows(
		"SELECT * FROM race WHERE id = 5"), []string{"5|spark"})

	// A row moves partitions inside one transaction: delete + append.
	spec := iceberg.NewPartitionSpec(pf(2, 1000, "v",
		iceberg.IdentityTransform{}))
	moves := l.create("moves", idName(), catalog.WithPartitionSpec(&spec))
	moves = l.appendRows(moves, [][]any{{1, "eu"}, {2, "eu"}, {3, "us"}},
		nil)
	tx := moves.NewTransaction()
	must(t, tx.Delete(l.ctx, idIn(2), nil))
	moved := arrowTable(t, moves.Schema(), [][]any{{2, "us"}})
	must(t, tx.AppendTable(l.ctx, moved, 10, nil))
	moved.Release()
	ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "the row moved", l.sparkRows("SELECT id, v, "+
		"_partition FROM moves"), []string{"1|eu|{v: eu}", "2|us|{v: us}",
		"3|us|{v: us}"})

	// In-place dedupe by overwriting the whole table.
	dupes := l.create("dupes", idName())
	dupes = l.appendRows(dupes, [][]any{{1, "a"}, {1, "a"}, {2, "b"}}, nil)
	dupes = l.appendRows(dupes, [][]any{{2, "b"}, {3, "c"}}, nil)
	unique := arrowTable(t, dupes.Schema(), [][]any{{1, "a"}, {2, "b"},
		{3, "c"}})
	ok[*table.Table](t)(dupes.OverwriteTable(l.ctx, unique, 10, nil))
	unique.Release()
	equalRows(t, "deduped", l.sparkRows("SELECT * FROM dupes"),
		[]string{"1|a", "2|b", "3|c"})
}

// G12 (cases 262, 267): a Debezium batch applied by iceberg-go (delete
// and append in one transaction) equals Spark's MERGE of the same batch.
func TestG12CDCBatchMatchesSparkMerge(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "name", iceberg.PrimitiveTypes.String, false),
		field(3, "lsn", iceberg.PrimitiveTypes.Int64, true),
	)
	base := [][]any{{1, "ann", 1}, {2, "bob", 1}, {3, "cy", 1}, {4, "di", 1}}
	goSide := l.appendRows(l.create("by_go", sc, catalog.WithProperties(
		props(append([]string{"format-version", "2"}, morProps...)...))),
		base, nil)
	l.appendRows(l.create("by_spark", sc, catalog.WithProperties(props(
		append([]string{"format-version", "2"}, morProps...)...))), base,
		nil)
	type change struct {
		op   string
		id   int64
		name any
		lsn  int64
	}
	// Out of order, with an update after a delete and a duplicate lsn.
	batch := []change{
		{"u", 1, "ann-2", 3}, {"u", 1, "ann-1", 2}, {"d", 2, nil, 2},
		{"c", 5, "eve", 2}, {"d", 3, nil, 2}, {"c", 3, "cy-again", 4},
		{"u", 4, "di-x", 2}, {"u", 4, "di-x", 2}, {"u", 6, "ghost", 5},
	}
	latest := map[int64]change{}
	for _, c := range batch {
		if prev, seen := latest[c.id]; !seen || c.lsn > prev.lsn {
			latest[c.id] = c
		}
	}
	var touched []int64
	var upserts [][]any
	for id, c := range latest {
		touched = append(touched, id)
		if c.op != "d" {
			upserts = append(upserts, []any{id, c.name, c.lsn})
		}
	}
	// The documented one-snapshot CDC flow: data files plus equality
	// deletes on the key, committed as one row delta.
	tx := goSide.NewTransaction()
	keys := ok[*iceberg.Schema](t)(sc.Select(true, "id"))
	var keyRows [][]any
	for _, id := range touched {
		keyRows = append(keyRows, []any{id})
	}
	deletes := ok[[]iceberg.DataFile](t)(tx.WriteEqualityDeletes(l.ctx,
		[]int{1}, batches(t, keys, keyRows)))
	arrowSchema := ok[*arrow.Schema](t)(table.SchemaToArrowSchema(
		goSide.Schema(), nil, true, false))
	var added []iceberg.DataFile
	for df, err := range table.WriteRecords(l.ctx, goSide, arrowSchema,
		batches(t, goSide.Schema(), upserts)) {
		must(t, err)
		added = append(added, df)
	}
	must(t, tx.NewRowDelta(iceberg.Properties{"cdc.max-lsn": "5"}).
		AddRows(added...).AddDeletes(deletes...).Commit(l.ctx))
	goSide = ok[*table.Table](t)(tx.Commit(l.ctx))

	var values []string
	for _, c := range batch {
		name := "NULL"
		if c.name != nil {
			name = "'" + c.name.(string) + "'"
		}
		values = append(values, fmt.Sprintf("('%s', %dL, %s, %dL)", c.op,
			c.id, name, c.lsn))
	}
	l.spark("MERGE INTO by_spark t USING (SELECT op, id, name, lsn FROM (" +
		"SELECT *, row_number() OVER (PARTITION BY id ORDER BY lsn DESC) " +
		"AS rn FROM VALUES " + strings.Join(values, ", ") +
		" AS c(op, id, name, lsn)) WHERE rn = 1) s ON t.id = s.id " +
		"WHEN MATCHED AND s.op = 'd' THEN DELETE " +
		"WHEN MATCHED THEN UPDATE SET name = s.name, lsn = s.lsn " +
		"WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT *")
	want := []string{"1|ann-2|3", "3|cy-again|4", "4|di-x|2", "5|eve|2",
		"6|ghost|5"}
	equalRows(t, "Spark MERGE", l.sparkRows("SELECT * FROM by_spark"), want)
	equalRows(t, "Go row delta", l.sparkRows("SELECT * FROM by_go"), want)
	equalRows(t, "Go reads its own", l.rows(goSide), want)
	ops := l.sparkOrdered("SELECT operation FROM db.by_go.snapshots " +
		"ORDER BY committed_at")
	if len(ops) != 2 {
		t.Fatalf("one CDC batch must be one snapshot, got %q", ops)
	}
	summary := goSide.CurrentSnapshot().Summary.Properties
	if got := summary["cdc.max-lsn"]; got != "5" {
		t.Errorf("snapshot property cdc.max-lsn = %q", got)
	}
}
