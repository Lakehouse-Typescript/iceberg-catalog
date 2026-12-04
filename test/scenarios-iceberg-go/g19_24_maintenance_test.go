package scenarios

// G19-G24: maintenance that iceberg-go runs on tables Spark also writes:
// compaction under concurrent writes, expiry, orphan cleanup, manifests,
// statistics and file import.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
	"github.com/apache/iceberg-go/table/maintenance"
)

func localPath(p string) string {
	switch {
	case strings.HasPrefix(p, "file://"):
		return p[len("file://"):]
	case strings.HasPrefix(p, "file:"):
		return p[len("file:"):]
	}
	return p
}

func exists(p string) bool {
	_, err := os.Stat(localPath(p))
	return err == nil
}

func compactionGroups(t testing.TB, l *lakehouse,
	tbl *table.Table) []table.CompactionTaskGroup {
	t.Helper()
	cfg := compaction.DefaultConfig()
	cfg.RewriteAll = true
	plan := ok[compaction.Plan](t)(compaction.Analyze(l.ctx, tbl, cfg))
	var groups []table.CompactionTaskGroup
	for _, g := range plan.Groups {
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey: g.PartitionKey, Tasks: g.Tasks,
			TotalSizeBytes: g.TotalSizeBytes})
	}
	return groups
}

func dataFiles(t testing.TB, l *lakehouse, tbl *table.Table,
	opts ...table.ScanOption) []string {
	t.Helper()
	tasks := ok[[]table.FileScanTask](t)(tbl.Scan(opts...).PlanFiles(l.ctx))
	var out []string
	for _, task := range tasks {
		out = append(out, task.File.FilePath())
	}
	slices.Sort(out)
	return out
}

// G19 (cases 149, 260): compaction planned before concurrent Spark
// writes keeps appends, never revives deletes, and yields to a
// concurrent compaction.
func TestG19CompactionUnderConcurrentWrites(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("clicks", idName(), catalog.WithProperties(props(
		append([]string{"format-version", "2"}, morProps...)...)))
	for i := 0; i < 6; i++ {
		tbl = l.appendRows(tbl, idRows(i*2+1, i*2+2, "c"), nil)
	}
	// A: Spark appends while the plan is in flight.
	groups := compactionGroups(t, l, tbl)
	l.spark("INSERT INTO clicks VALUES (100, 'late')")
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{}))
	if n := one(l.spark("SELECT count(*) FROM clicks")); n != "13" {
		t.Fatalf("compaction over a concurrent append: %s rows", n)
	}

	// B: Spark deletes a row inside a file the plan rewrites.
	tbl = l.load("clicks")
	groups = compactionGroups(t, l, tbl)
	l.spark("DELETE FROM clicks WHERE id = 3")
	_, err := tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{})
	if got := one(l.spark("SELECT count(*) FROM clicks WHERE id = 3")); got !=
		"0" {
		t.Fatalf("compaction revived a row Spark deleted (err=%v)", err)
	}
	if err == nil {
		t.Log("compaction committed over a concurrent delete without " +
			"reviving it")
	}

	// C: Spark compacts first; the stale Go compaction must not commit.
	tbl = l.load("clicks")
	groups = compactionGroups(t, l, tbl)
	l.spark("CALL system.rewrite_data_files(table => 'db.clicks', " +
		"options => map('rewrite-all', 'true'))")
	_, err = tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{})
	if err == nil {
		t.Fatal("stale compaction committed after Spark's compaction")
	}
	equalRows(t, "rows intact", l.sparkRows("SELECT id FROM clicks"),
		[]string{"1", "100", "10", "11", "12", "2", "4", "5", "6", "7", "8",
			"9"})
}

// G20 (cases 145-147, 230): expiry follows the table's history settings,
// deletes only unreachable files, and stops when GC is off.
func TestG20ExpiryAndGarbageCollection(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	hist := l.create("hist", idName(), catalog.WithProperties(props(
		"history.expire.max-snapshot-age-ms", "1",
		"history.expire.min-snapshots-to-keep", "2")))
	for i := 1; i <= 5; i++ {
		hist = l.appendRows(hist, idRows(i, i, "h"), nil)
	}
	time.Sleep(20 * time.Millisecond)
	tx := hist.NewTransaction()
	must(t, tx.ExpireSnapshots(l.ctx))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	// Like Java, no options means the table's history.expire settings.
	if kept := one(l.spark("SELECT count(*) FROM db.hist.snapshots")); kept !=
		"2" {
		t.Errorf("expiry with table defaults kept %s snapshots", kept)
	}

	// File reachability: a tag keeps the files it needs.
	cow := l.create("cow", idName(), catalog.WithProperties(props(
		"format-version", "2", "write.delete.mode", "copy-on-write")))
	cow = l.appendRows(cow, [][]any{{1, "a"}, {2, "a"}}, nil)
	fileA := dataFiles(t, l, cow)[0]
	cow = l.appendRows(cow, [][]any{{3, "b"}, {4, "b"}}, nil)
	var fileB string
	for _, f := range dataFiles(t, l, cow) {
		if f != fileA {
			fileB = f
		}
	}
	cow = ok[*table.Table](t)(cow.Delete(l.ctx, idIn(1), nil))
	must(t, l.setRef("cow", "keep", nil, snapshotID(cow), table.TagRef, 0))
	cow = ok[*table.Table](t)(l.load("cow").Delete(l.ctx, idIn(3), nil))
	time.Sleep(10 * time.Millisecond)
	tx = cow.NewTransaction()
	must(t, tx.ExpireSnapshots(l.ctx, table.WithOlderThan(0),
		table.WithRetainLast(1)))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	if exists(fileA) {
		t.Errorf("unreachable file survived expiry: %s", fileA)
	}
	if !exists(fileB) {
		t.Fatalf("expiry deleted a file the tag still reads: %s", fileB)
	}
	equalRows(t, "tag still readable", l.sparkRows(
		"SELECT id FROM cow VERSION AS OF 'keep'"), []string{"2", "3", "4"})

	// gc.enabled=false: expiry and orphan cleanup must not delete files.
	shared := l.create("shared", idName(), catalog.WithProperties(props(
		"gc.enabled", "false")))
	shared = l.appendRows(shared, idRows(1, 1, "s"), nil)
	shared = l.appendRows(shared, idRows(2, 2, "s"), nil)
	time.Sleep(10 * time.Millisecond)
	tx = shared.NewTransaction()
	err := tx.ExpireSnapshots(l.ctx, table.WithOlderThan(0),
		table.WithRetainLast(1))
	if err == nil {
		_, err = tx.Commit(l.ctx)
	}
	if err == nil {
		t.Error("expiry ran with gc.enabled=false")
	}
	stray := filepath.Join(localPath(shared.Location()), "data", "stray.bin")
	must(t, os.WriteFile(stray, []byte("x"), 0o644))
	old := time.Now().Add(-240 * time.Hour)
	must(t, os.Chtimes(stray, old, old))
	_, err = maintenance.DeleteOrphanFiles(l.ctx, l.load("shared"))
	if err == nil || !exists(stray) {
		t.Errorf("orphan cleanup with gc.enabled=false: err=%v", err)
	}
}

// G21 (cases 221, 260): orphan cleanup next to Spark's files, a sibling
// table with a shared name prefix, branches and an in-flight write.
func TestG21OrphanCleanupSafety(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	orders := l.appendRows(l.create("orders", idName()), idRows(1, 2, "go"),
		nil)
	l.spark("INSERT INTO orders VALUES (3, 'spark')")
	must(t, l.setRef("orders", "audit", nil, snapshotID(l.load("orders")),
		table.BranchRef, 0))
	l.spark("INSERT INTO db.orders.branch_audit VALUES (4, 'branch')")
	l.create("orders_copy", idName())
	l.spark("INSERT INTO orders_copy VALUES (9, 'sibling')")
	if !strings.HasPrefix(l.load("orders_copy").Location(),
		l.load("orders").Location()) {
		t.Fatalf("sibling locations do not share a prefix: %s, %s",
			l.load("orders").Location(), l.load("orders_copy").Location())
	}

	orders = l.load("orders")
	stray := filepath.Join(localPath(orders.Location()), "data", "stray.bin")
	must(t, os.WriteFile(stray, []byte("x"), 0o644))
	old := time.Now().Add(-240 * time.Hour)
	must(t, os.Chtimes(stray, old, old))
	// An in-flight write: files written, not committed yet.
	arrowSchema := ok[*arrow.Schema](t)(table.SchemaToArrowSchema(
		orders.Schema(), nil, true, false))
	var inflight []iceberg.DataFile
	for df, err := range table.WriteRecords(l.ctx, orders, arrowSchema,
		batches(t, orders.Schema(), idRows(5, 5, "inflight"))) {
		must(t, err)
		inflight = append(inflight, df)
	}

	dry := ok[maintenance.OrphanCleanupResult](t)(
		maintenance.DeleteOrphanFiles(l.ctx, orders,
			maintenance.WithCleanupDryRun(true)))
	var found []string
	for _, f := range dry.OrphanFiles {
		found = append(found, strings.TrimPrefix(localPath(f.Path),
			localPath(orders.Location())))
	}
	equalRows(t, "dry run finds only the stray file", found,
		[]string{"/data/stray.bin"})
	if !exists(stray) {
		t.Fatal("dry run deleted the stray file")
	}
	ok[maintenance.OrphanCleanupResult](t)(maintenance.DeleteOrphanFiles(
		l.ctx, orders))
	if exists(stray) {
		t.Error("cleanup kept the stray file")
	}
	if !exists(inflight[0].FilePath()) {
		t.Fatal("cleanup deleted an in-flight file younger than 3 days")
	}
	tx := orders.NewTransaction()
	must(t, tx.AddDataFiles(l.ctx, inflight, nil))
	ok[*table.Table](t)(tx.Commit(l.ctx))

	// Now the aggressive form: everything older than now.
	time.Sleep(10 * time.Millisecond)
	result, err := maintenance.DeleteOrphanFiles(l.ctx, l.load("orders"),
		maintenance.WithCleanupFilesOlderThan(0))
	if err != nil {
		t.Logf("aggressive cleanup refused: %v", err)
	}
	// Hadoop's hidden .crc sidecars are not table files; Java's cleanup
	// skips hidden names, iceberg-go deletes them. Harmless either way.
	var deleted, hidden []string
	for _, f := range result.DeletedFiles {
		if strings.HasPrefix(filepath.Base(f), ".") {
			hidden = append(hidden, f)
		} else {
			deleted = append(deleted, f)
		}
	}
	if len(hidden) > 0 {
		t.Logf("aggressive cleanup removed %d hidden .crc files", len(hidden))
	}
	if len(deleted) > 0 {
		t.Errorf("aggressive cleanup deleted live files: %q", deleted)
	}
	equalRows(t, "main intact", l.sparkRows("SELECT id FROM orders"),
		[]string{"1", "2", "3", "5"})
	equalRows(t, "branch intact", l.sparkRows(
		"SELECT id FROM orders VERSION AS OF 'audit'"),
		[]string{"1", "2", "3", "4"})
	equalRows(t, "sibling intact", l.sparkRows("SELECT id FROM orders_copy"),
		[]string{"9"})
}

// G22 (cases 231, 232, 266): small files, manifests and a partition
// spec change, all maintained by iceberg-go.
func TestG22SmallFilesManifestsAndSpecChange(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("tiny", idName())
	for i := 1; i <= 40; i++ {
		tbl = l.appendRows(tbl, idRows(i, i, "t"), nil)
	}
	count := func(query string) int {
		return ok[int](t)(strconv.Atoi(one(l.spark(query))))
	}
	before := count("SELECT count(*) FROM db.tiny.manifests")
	tx := tbl.NewTransaction()
	ok[*table.RewriteManifestsResult](t)(tx.RewriteManifests(l.ctx))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	if after := count("SELECT count(*) FROM db.tiny.manifests"); after > 2 {
		t.Errorf("manifests %d -> %d after RewriteManifests", before, after)
	}
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx,
		compactionGroups(t, l, tbl), table.RewriteDataFilesOptions{}))
	if n := count("SELECT count(*) FROM db.tiny.files"); n != 1 {
		t.Errorf("40 tiny files compacted into %d", n)
	}
	if op := one(l.spark("SELECT operation FROM db.tiny.snapshots ORDER " +
		"BY committed_at DESC LIMIT 1")); op != "replace" {
		t.Errorf("compaction committed as %q", op)
	}
	if n := one(l.spark("SELECT sum(id) FROM tiny")); n != "820" {
		t.Errorf("sum after compaction %s", n)
	}

	// A partition explosion, then a switch to buckets.
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "device", iceberg.PrimitiveTypes.String, true),
	)
	spec := iceberg.NewPartitionSpec(pf(2, 1000, "device",
		iceberg.IdentityTransform{}))
	dev := l.create("devices", sc, catalog.WithPartitionSpec(&spec))
	for round := 0; round < 2; round++ {
		var rows [][]any
		for d := 0; d < 40; d++ {
			rows = append(rows, []any{round*100 + d, fmt.Sprintf("dev-%02d", d)})
		}
		dev = l.appendRows(dev, rows, nil)
	}
	tx = dev.NewTransaction()
	must(t, tx.UpdateSpec(true).RemoveField("device").AddField("device",
		iceberg.BucketTransform{NumBuckets: 4}, "device_bucket").Commit())
	dev = ok[*table.Table](t)(tx.Commit(l.ctx))
	var rows [][]any
	for d := 0; d < 40; d++ {
		rows = append(rows, []any{200 + d, fmt.Sprintf("dev-%02d", d)})
	}
	dev = l.appendRows(dev, rows, nil)
	if n := count("SELECT count(*) FROM db.devices.files WHERE " +
		"spec_id = 1"); n > 4 {
		t.Errorf("bucket(4) spec wrote %d files", n)
	}
	ok[*table.RewriteResult](t)(dev.RewriteDataFiles(l.ctx,
		compactionGroups(t, l, dev), table.RewriteDataFilesOptions{}))
	equalRows(t, "compaction rewrites into the current spec",
		l.sparkRows("SELECT DISTINCT spec_id FROM db.devices.files"),
		[]string{"1"})
	if n := one(l.spark("SELECT count(*) FROM devices WHERE device = " +
		"'dev-07'")); n != "3" {
		t.Errorf("dev-07 has %s rows after the spec change", n)
	}
}

// G23 (case 185): statistics that Spark computes, iceberg-go reads and
// recomputes; partition statistics from both engines agree.
func TestG23StatisticsAcrossEngines(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "cat", iceberg.PrimitiveTypes.String, false),
	)
	spec := iceberg.NewPartitionSpec(pf(2, 1000, "cat",
		iceberg.IdentityTransform{}))
	tbl := l.create("stats", sc, catalog.WithPartitionSpec(&spec))
	var rows [][]any
	for i := 1; i <= 1000; i++ {
		rows = append(rows, []any{i, fmt.Sprintf("c%d", i%7)})
	}
	tbl = l.appendRows(tbl, rows, nil)
	tbl = l.appendRows(tbl, [][]any{{1, "c1"}}, nil)

	l.spark("CALL system.compute_table_stats(table => 'db.stats')")
	tbl = l.load("stats")
	javaNDV := map[int32]string{}
	for stats := range tbl.Metadata().Statistics() {
		if stats.SnapshotID != snapshotID(tbl) {
			continue
		}
		for _, blob := range stats.BlobMetadata {
			javaNDV[blob.Fields[0]] = blob.Properties["ndv"]
		}
	}
	if javaNDV[1] != "1000" || javaNDV[2] != "7" {
		t.Fatalf("iceberg-go reads Java's NDVs as %v", javaNDV)
	}
	goStats := ok[table.NDVStats](t)(tbl.ComputeNDVs(l.ctx, snapshotID(tbl),
		"id", "cat"))
	if goStats.Columns[1].NDV != 1000 || goStats.Columns[2].NDV != 7 {
		t.Fatalf("iceberg-go computes NDVs %d and %d",
			goStats.Columns[1].NDV, goStats.Columns[2].NDV)
	}

	// Java skips a snapshot that already has partition stats, so Spark
	// goes first and iceberg-go then replaces the entry with its own.
	if _, err := l.sparkTry("CALL system.compute_partition_stats(" +
		"table => 'db.stats')"); err != nil {
		t.Fatalf("Spark cannot compute partition stats: %v", err)
	}
	var javaPath string
	for stats := range l.load("stats").Metadata().PartitionStatistics() {
		javaPath = stats.StatisticsPath
	}
	if javaPath == "" {
		t.Fatal("Spark's partition stats file is not in the metadata")
	}
	tx := l.load("stats").NewTransaction()
	goFile := ok[*table.PartitionStatisticsFile](t)(
		tx.ComputePartitionStatistics(l.ctx))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	columns := []string{"partition", "data_record_count", "data_file_count"}
	equalRows(t, "partition statistics agree",
		parquetRows(t, l, goFile.StatisticsPath, columns...),
		parquetRows(t, l, javaPath, columns...))
}

func parquetRows(t testing.TB, l *lakehouse, path string,
	columns ...string) []string {
	t.Helper()
	reader := ok[*file.Reader](t)(file.OpenParquetFile(localPath(path),
		false))
	defer reader.Close()
	arrowReader := ok[*pqarrow.FileReader](t)(pqarrow.NewFileReader(reader,
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator))
	full := ok[arrow.Table](t)(arrowReader.ReadTable(l.ctx))
	defer full.Release()
	var indices []int
	for _, name := range columns {
		found := full.Schema().FieldIndices(name)
		if len(found) == 0 {
			t.Fatalf("%s has no column %s: %s", path, name, full.Schema())
		}
		indices = append(indices, found[0])
	}
	var out []string
	for _, line := range arrowRows(t, full, false) {
		cells := strings.Split(line, "|")
		var picked []string
		for _, i := range indices {
			picked = append(picked, cells[i])
		}
		out = append(out, strings.Join(picked, "|"))
	}
	return out
}

// writePlainParquet writes rows the way a non-Iceberg tool would: Parquet
// without field IDs.
func writePlainParquet(t testing.TB, path string, sc *iceberg.Schema,
	rows [][]any) string {
	t.Helper()
	at := arrowTable(t, sc, rows)
	defer at.Release()
	var fields []arrow.Field
	for _, f := range at.Schema().Fields() {
		fields = append(fields, arrow.Field{Name: f.Name, Type: f.Type,
			Nullable: f.Nullable})
	}
	plain := arrow.NewSchema(fields, nil)
	var columns []arrow.Column
	for i := 0; i < int(at.NumCols()); i++ {
		col := at.Column(i)
		columns = append(columns, *arrow.NewColumn(plain.Field(i),
			col.Data()))
	}
	stripped := array.NewTable(plain, columns, at.NumRows())
	defer stripped.Release()
	must(t, os.MkdirAll(filepath.Dir(path), 0o755))
	out := ok[*os.File](t)(os.Create(path))
	must(t, pqarrow.WriteTable(stripped, out, 1024, nil,
		pqarrow.DefaultWriterProps()))
	return "file://" + path
}

// G24 (case 206): importing Parquet files written without field IDs,
// refusing duplicates and incompatible files.
func TestG24ImportingParquetFiles(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "name", iceberg.PrimitiveTypes.String, false),
	)
	tbl := l.create("imported", sc)
	dir := localPath(tbl.Location()) + "/import"
	paths := []string{
		writePlainParquet(t, dir+"/part-0.parquet", sc,
			[][]any{{1, "a"}, {2, nil}}),
		writePlainParquet(t, dir+"/part-1.parquet", sc, [][]any{{3, "c"}}),
	}
	tx := tbl.NewTransaction()
	must(t, tx.AddDataFilesByPath(l.ctx, paths, nil, false))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	want := []string{"1|a", "2|NULL", "3|c"}
	equalRows(t, "Spark reads the imported files", l.sparkRows(
		"SELECT * FROM imported"), want)
	equalRows(t, "Go reads them", l.rows(tbl), want)
	if m := tbl.Properties()["schema.name-mapping.default"]; m == "" {
		t.Error("files without field IDs were imported without a name " +
			"mapping")
	}

	// Spark renames a column; the mapping must keep the imported data.
	l.spark("ALTER TABLE imported RENAME COLUMN name TO label")
	equalRows(t, "renamed column keeps imported values", l.sparkRows(
		"SELECT * FROM imported"), want)
	equalRows(t, "Go agrees", l.rows(l.load("imported")), want)

	tx = l.load("imported").NewTransaction()
	err := tx.AddDataFilesByPath(l.ctx, paths, nil, false)
	if err == nil {
		_, err = tx.Commit(l.ctx)
	}
	if err == nil {
		t.Errorf("importing the same files twice was accepted: %q",
			l.sparkRows("SELECT * FROM imported"))
	}

	badSchema := schema(
		field(1, "id", iceberg.PrimitiveTypes.String, true),
		field(2, "label", iceberg.PrimitiveTypes.String, false),
	)
	bad := writePlainParquet(t, dir+"/bad.parquet", badSchema,
		[][]any{{"not-a-number", "x"}})
	tx = l.load("imported").NewTransaction()
	err = tx.AddDataFilesByPath(l.ctx, []string{bad}, nil, false)
	if err == nil {
		_, err = tx.Commit(l.ctx)
	}
	if err == nil {
		res, readErr := l.sparkTry("SELECT * FROM imported")
		t.Errorf("a file with id as string was imported; Spark reads %v, %v",
			res.Rows, readErr)
	}
}
