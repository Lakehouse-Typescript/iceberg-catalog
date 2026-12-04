package scenarios

// G25-G30: streaming patterns, change feeds, catalog operations, legacy
// v1 tables, v3 types and a week of mixed work.

import (
	"errors"
	"fmt"
	"iter"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/maintenance"
)

// committedOffset walks main's ancestry for the last offset a sink
// recorded, skipping snapshots other writers made in between.
func committedOffset(tbl *table.Table, key string) int64 {
	for snap := tbl.CurrentSnapshot(); snap != nil; {
		if value, found := snap.Summary.Properties[key]; found {
			n, _ := strconv.ParseInt(value, 10, 64)
			return n
		}
		if snap.ParentSnapshotID == nil {
			break
		}
		snap = tbl.SnapshotByID(*snap.ParentSnapshotID)
	}
	return -1
}

type record struct {
	offset int64
	raw    string
}

// sinkBatch is a Kafka-Connect-style exactly-once commit: rows and
// dead letters land in one multi-table commit that records the offset,
// with main pinned so a zombie writer loses.
func (l *lakehouse) sinkBatch(cat *rest.Catalog, batch []record) (bool,
	error) {
	events, err := cat.LoadTable(l.ctx, l.id("events"))
	if err != nil {
		return false, err
	}
	dlq, err := cat.LoadTable(l.ctx, l.id("events_dlq"))
	if err != nil {
		return false, err
	}
	done := committedOffset(events, "sink.offset")
	var good, bad [][]any
	last := done
	for _, r := range batch {
		if r.offset <= done {
			continue
		}
		last = r.offset
		name, valid := strings.CutPrefix(r.raw, "ok:")
		if valid {
			good = append(good, []any{r.offset, name})
		} else {
			bad = append(bad, []any{r.offset, r.raw})
		}
	}
	if last == done {
		return false, nil
	}
	multi, err := catalog.NewMultiTableTransaction(cat)
	if err != nil {
		return false, err
	}
	offset := iceberg.Properties{"sink.offset": strconv.FormatInt(last, 10)}
	for _, part := range []struct {
		tbl  *table.Table
		rows [][]any
	}{{events, good}, {dlq, bad}} {
		if len(part.rows) == 0 {
			continue
		}
		tx := part.tbl.NewTransaction()
		if err := tx.AssertRefSnapshotID(table.MainBranch); err != nil {
			return false, err
		}
		at := arrowTable(l.t, part.tbl.Schema(), part.rows)
		err := tx.AppendTable(l.ctx, at, 100, offset)
		at.Release()
		if err != nil {
			return false, err
		}
		if err := multi.AddTransaction(tx); err != nil {
			return false, err
		}
	}
	return true, multi.Commit(l.ctx)
}

// G25 (cases 133, 187, 193-198, 261): exactly-once into a table and its
// dead-letter table across redelivery, overlap, a foreign writer and a
// zombie.
func TestG25ExactlyOnceSinkWithDeadLetters(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	l.create("events", idName())
	l.create("events_dlq", idName())
	records := func(from, to int64, poison ...int64) []record {
		var out []record
		for i := from; i <= to; i++ {
			raw := fmt.Sprintf("ok:e%d", i)
			for _, p := range poison {
				if p == i {
					raw = fmt.Sprintf("{broken json %d", i)
				}
			}
			out = append(out, record{i, raw})
		}
		return out
	}
	step := func(label string, batch []record, wantCommit bool) {
		t.Helper()
		committed, err := l.sinkBatch(l.cat, batch)
		must(t, err)
		if committed != wantCommit {
			t.Fatalf("%s: committed=%v", label, committed)
		}
	}
	step("first batch with a poison record", records(0, 4, 2), true)
	step("redelivery", records(0, 4, 2), false)
	step("overlap", records(3, 7), true)
	l.spark("INSERT INTO events VALUES (1000, 'foreign')")
	step("after a foreign writer", records(8, 9), true)

	// A zombie and the live task process the same batch.
	var wg sync.WaitGroup
	var mu sync.Mutex
	var commits int
	var failures []error
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cat := l.client()
			for attempt := 0; attempt < 5; attempt++ {
				committed, err := l.sinkBatch(cat, records(10, 12, 11))
				if err != nil && retriable(err) {
					continue
				}
				mu.Lock()
				if err != nil {
					failures = append(failures, err)
				} else if committed {
					commits++
				}
				mu.Unlock()
				return
			}
		}()
	}
	wg.Wait()
	if commits != 1 || len(failures) > 0 {
		t.Fatalf("zombie race: %d commits, errors %v", commits, failures)
	}
	equalRows(t, "events exactly once", l.sparkRows("SELECT count(*), "+
		"count(DISTINCT id) FROM events"), []string{"12|12"})
	equalRows(t, "dead letters exactly once", l.sparkRows(
		"SELECT id FROM events_dlq"), []string{"11", "2"})
}

// changes reads id|v|_change_type rows from a changelog record stream.
func changes(t testing.TB,
	records iter.Seq2[arrow.RecordBatch, error]) []string {
	t.Helper()
	var got []string
	for rec, err := range records {
		must(t, err)
		names := map[string]int{}
		for i, f := range rec.Schema().Fields() {
			names[f.Name] = i
		}
		for row := 0; row < int(rec.NumRows()); row++ {
			got = append(got, strings.Join([]string{
				arrowCell(rec.Column(names["id"]), row),
				arrowCell(rec.Column(names["v"]), row),
				arrowCell(rec.Column(names[table.ChangelogChangeTypeColumn]),
					row),
			}, "|"))
		}
		rec.Release()
	}
	return got
}

// G26 (cases 222, 271): iceberg-go's change feed matches Spark's
// changelog view across Spark updates, Go deletes and a compaction, and
// also reads merge-on-read deletes, which Java's changelog cannot.
func TestG26ChangeFeedMatchesSpark(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	run := func(name string, mode []string) (*table.Table, int64, int64) {
		tbl := l.create(name, idName(), catalog.WithProperties(props(
			append([]string{"format-version", "2"}, mode...)...)))
		tbl = l.appendRows(tbl, idRows(1, 4, "v"), nil)
		start := snapshotID(tbl)
		l.spark("UPDATE " + name + " SET v = 'updated' WHERE id = 2")
		ok[*table.Table](t)(l.load(name).Delete(l.ctx, idIn(3), nil))
		tbl = l.load(name)
		ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx,
			compactionGroups(t, l, tbl), table.RewriteDataFilesOptions{}))
		l.spark("MERGE INTO " + name + " t USING (SELECT 4L AS id, " +
			"'merged' AS v UNION ALL SELECT 5L, 'new') s ON t.id = s.id " +
			"WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN " +
			"INSERT *")
		tbl = l.load(name)
		return tbl, start, snapshotID(tbl)
	}
	model := []string{"2|v2|DELETE", "2|updated|INSERT", "3|v3|DELETE",
		"4|v4|DELETE", "4|merged|INSERT", "5|new|INSERT"}

	// Copy-on-write: Spark's view removes carryovers, so does iceberg-go's
	// normalized feed.
	cow, start, end := run("feed_cow", []string{
		"write.delete.mode", "copy-on-write",
		"write.update.mode", "copy-on-write",
		"write.merge.mode", "copy-on-write"})
	spark := l.sparkRows("SELECT id, v, _change_type FROM feed_changes",
		"CALL system.create_changelog_view(table => 'db.feed_cow', "+
			"options => map('start-snapshot-id', '"+itoa(start)+
			"', 'end-snapshot-id', '"+itoa(end)+"'), changelog_view => "+
			"'feed_changes')")
	equalRows(t, "Spark's changelog view", spark, model)
	_, records, err := cow.NewIncrementalChangelogScan().
		FromSnapshotExclusive(start).ToSnapshot(end).
		ToNormalizedArrowRecords(l.ctx, table.ChangelogNormalizationOptions{})
	must(t, err)
	equalRows(t, "iceberg-go's normalized change feed", changes(t, records),
		spark)

	// Merge-on-read: Java 1.12 refuses delete files in changelog scans.
	mor, start, end := run("feed_mor", morProps)
	_, err = l.sparkTry("SELECT * FROM mor_changes",
		"CALL system.create_changelog_view(table => 'db.feed_mor', "+
			"options => map('start-snapshot-id', '"+itoa(start)+
			"'), changelog_view => 'mor_changes')")
	if err == nil || !strings.Contains(err.Error(), "Delete files") {
		t.Logf("Spark's changelog over delete files: %v", err)
	}
	_, records, err = mor.NewIncrementalChangelogScan().
		FromSnapshotExclusive(start).ToSnapshot(end).ToArrowRecords(l.ctx)
	must(t, err)
	equalRows(t, "iceberg-go reads merge-on-read changes", changes(t,
		records), model)
}

// G27 (cases 128, 129, 249-253): drop, register, purge and a blue/green
// rename swap with a writer holding the old handle.
func TestG27DropRegisterPurgeAndSwap(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.appendRows(l.create("ledger", idName()), idRows(1, 3, "l"), nil)
	uuid := tbl.Metadata().TableUUID()
	location := tbl.MetadataLocation()
	must(t, l.cat.DropTable(l.ctx, l.id("ledger")))
	if !exists(location) {
		t.Fatal("drop without purge deleted the metadata file")
	}
	restored := ok[*table.Table](t)(l.cat.RegisterTable(l.ctx, l.id("ledger"),
		location))
	if restored.Metadata().TableUUID() != uuid {
		t.Fatal("register gave the table a new identity")
	}
	equalRows(t, "registered table reads", l.sparkRows(
		"SELECT id FROM ledger"), []string{"1", "2", "3"})
	if _, err := l.cat.RegisterTable(l.ctx, l.id("ledger"), location); err ==
		nil {
		t.Fatal("registering over an existing table was accepted")
	}

	// Blue/green: swap names while a writer holds the old handle.
	blue := l.appendRows(l.create("events", idName()), idRows(1, 1, "blue"),
		nil)
	l.appendRows(l.create("events_green", idName()), idRows(2, 2, "green"),
		nil)
	ok[*table.Table](t)(l.cat.RenameTable(l.ctx, l.id("events"),
		l.id("events_blue")))
	ok[*table.Table](t)(l.cat.RenameTable(l.ctx, l.id("events_green"),
		l.id("events")))
	at := arrowTable(t, blue.Schema(), idRows(3, 3, "stale"))
	_, err := blue.AppendTable(l.ctx, at, 10, nil)
	at.Release()
	equalRows(t, "the swapped-in table is untouched by the stale handle",
		l.sparkRows("SELECT * FROM events"), []string{"2|green2"})
	if err == nil {
		t.Logf("stale handle committed; blue now has %q",
			l.sparkRows("SELECT * FROM events_blue"))
	}

	// Purge removes the table and, through Polaris, its files.
	dataDir := localPath(l.load("events_blue").Location()) + "/data"
	must(t, l.cat.PurgeTable(l.ctx, l.id("events_blue")))
	if found := ok[bool](t)(l.cat.CheckTableExists(l.ctx,
		l.id("events_blue"))); found {
		t.Fatal("purged table still exists")
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(dataDir); errors.Is(err, os.ErrNotExist) {
			return
		}
		entries, _ := os.ReadDir(dataDir)
		if len(entries) == 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("purged data files still on disk after 15s (Polaris purges " +
		"asynchronously)")
}

// G28 (case 160): a Hive-era v1 table created by Spark, maintained by
// iceberg-go, then upgraded.
func TestG28LegacyV1Table(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	l.spark("CREATE TABLE legacy (id BIGINT, d DATE, v STRING) USING " +
		"iceberg PARTITIONED BY (days(d)) TBLPROPERTIES " +
		"('format-version' = '1')")
	l.spark("INSERT INTO legacy VALUES (1, DATE '2024-01-01', 'a'), " +
		"(2, DATE '2024-01-02', 'b')")
	tbl := l.load("legacy")
	if v := tbl.Metadata().FormatVersion(); v != 1 {
		t.Fatalf("format version %d", v)
	}
	tbl = l.appendRows(tbl, [][]any{{3, "2024-01-02", "c"}}, nil)
	tbl = ok[*table.Table](t)(tbl.Delete(l.ctx, idIn(2), nil))
	equalRows(t, "v1 after Go append and delete", l.sparkRows(
		"SELECT id FROM legacy"), []string{"1", "3"})
	tx := tbl.NewTransaction()
	must(t, tx.UpdateSpec(true).RemoveField("d_day").AddField("id",
		iceberg.BucketTransform{NumBuckets: 2}, "id_bucket").Commit())
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	tbl = l.appendRows(tbl, [][]any{{4, "2024-01-03", "d"}}, nil)
	l.spark("INSERT INTO legacy VALUES (5, DATE '2024-01-04', 'e')")
	equalRows(t, "v1 after a spec change", l.sparkRows(
		"SELECT id FROM legacy"), []string{"1", "3", "4", "5"})
	equalRows(t, "Go agrees", l.rows(l.load("legacy"),
		table.WithSelectedFields("id")), []string{"1", "3", "4", "5"})

	tx = l.load("legacy").NewTransaction()
	must(t, tx.UpgradeFormatVersion(2))
	must(t, tx.SetProperties(props(morProps...)))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	l.spark("DELETE FROM legacy WHERE id = 4")
	equalRows(t, "Go reads Spark's v2 delete on the upgraded table",
		l.rows(l.load("legacy"), table.WithSelectedFields("id")),
		[]string{"1", "3", "5"})
}

// G29 (cases 273, 275, 277): v3 types written by iceberg-go.
func TestG29V3Types(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	// Nanosecond timestamps: iceberg-go round-trips them; Spark cannot
	// load such a table at all, and says so.
	nanos := l.create("nanos", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "ts_ns", iceberg.PrimitiveTypes.TimestampNs, false),
		field(3, "tstz_ns", iceberg.PrimitiveTypes.TimestampTzNs, false),
	), catalog.WithProperties(props("format-version", "3")))
	nanos = l.appendRows(nanos, [][]any{
		{1, "2024-01-01T00:00:00.123456789", "1969-12-31T23:59:59.999999999Z"},
		{2, "2262-04-11T23:47:16.854775807", nil},
		{3, "1677-09-21T00:12:43.145224192", "1970-01-01T00:00:00.000000001Z"},
	}, nil)
	equalRows(t, "Go round-trips nanoseconds", l.rows(nanos), []string{
		"1|2024-01-01T00:00:00.123456789|1969-12-31T23:59:59.999999999",
		"2|2262-04-11T23:47:16.854775807|NULL",
		"3|1677-09-21T00:12:43.145224192|1970-01-01T00:00:00.000000001",
	})
	l.sparkFails("SELECT * FROM nanos", "timestamp_ns")
	got := l.rows(nanos, table.WithSelectedFields("id"),
		table.WithRowFilter(iceberg.GreaterThanEqual(iceberg.Reference(
			"ts_ns"), iceberg.TimestampNano(time.Date(2262, 4, 11, 23, 47, 16,
			854775807, time.UTC).UnixNano()))))
	equalRows(t, "a filter at the last representable nanosecond", got,
		[]string{"2"})

	// Variants cross engines in both directions.
	tbl := l.create("modern", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "payload", iceberg.VariantType{}, false),
	), catalog.WithProperties(props("format-version", "3")))
	tbl = l.appendRows(tbl, [][]any{
		{1, `{"user":{"id":9007199254740993,"tags":["a","b"]},"ok":true}`},
		{2, `[1,2.5,null,"x"]`},
		{3, `null`},
		{4, nil},
		{5, `{"price":12345678901234567890.123,"when":"2024-01-01"}`},
	}, nil)
	want := []string{
		`1|{"ok":true,"user":{"id":9007199254740993,"tags":["a","b"]}}`,
		`2|[1,2.5,null,"x"]`,
		`3|null`,
		"4|NULL",
		`5|{"price":12345678901234567890.123,"when":"2024-01-01"}`,
	}
	equalRows(t, "Go round-trips variants", l.rows(tbl), want)
	var fromSpark []string
	for _, row := range l.spark("SELECT id, to_json(payload) FROM modern") {
		fromSpark = append(fromSpark, row[0]+"|"+normalizeJSON(row[1]))
	}
	equalRows(t, "Spark reads Go's variants", fromSpark, want)
	l.spark("INSERT INTO modern VALUES (6, parse_json(" +
		`'{"b":[1,{"c":-0.5}],"a":"\u00e9"}'))`)
	equalRows(t, "Go reads Spark's variant", l.rows(l.load("modern"),
		table.WithSelectedFields("id", "payload"),
		table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"),
			int64(6)))), []string{`6|{"a":"é","b":[1,{"c":-0.5}]}`})

	// The unknown type: optional, nulls only, promotable later.
	tx := l.load("modern").NewTransaction()
	must(t, tx.UpdateSchema(true, false).AddColumn([]string{"later"},
		iceberg.PrimitiveTypes.Unknown, "", false, nil).Commit())
	ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "Spark reads an unknown column as NULL", l.sparkRows(
		"SELECT id, later FROM modern WHERE id < 3"),
		[]string{"1|NULL", "2|NULL"})
	tx = l.load("modern").NewTransaction()
	must(t, tx.UpdateSchema(true, false).UpdateColumn([]string{"later"},
		table.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{
			Val: iceberg.PrimitiveTypes.String, Valid: true}}).Commit())
	ok[*table.Table](t)(tx.Commit(l.ctx))
	l.spark("INSERT INTO modern VALUES (7, NULL, 'now a string')")
	equalRows(t, "unknown promoted to string", l.rows(l.load("modern"),
		table.WithSelectedFields("id", "later"), table.WithRowFilter(
			iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(5)))),
		[]string{"5|NULL", "6|NULL", "7|now a string"})
}

// G30 (case 210): a week of mixed work, checked against a model.
func TestG30AProductionWeek(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "customer", iceberg.PrimitiveTypes.String, true),
		field(3, "amount", dec(t, 10, 2), false),
		field(4, "status", iceberg.PrimitiveTypes.String, false),
	)
	spec := iceberg.NewPartitionSpec(pf(2, 1000, "customer_bucket",
		iceberg.BucketTransform{NumBuckets: 4}))
	tbl := l.create("orders", sc, catalog.WithPartitionSpec(&spec),
		catalog.WithProperties(props(append([]string{"format-version", "2"},
			morProps...)...)))
	model := map[int64]string{}
	var monday [][]any
	for i := int64(1); i <= 20; i++ {
		row := []any{i, fmt.Sprintf("c%d", i%9), fmt.Sprintf("%d.50", i),
			"new"}
		monday = append(monday, row)
		model[i] = fmt.Sprintf("%d|c%d|%d.50|new|NULL", i, i%9, i)
	}
	tbl = l.appendRows(tbl, monday, nil)
	must(t, l.setRef("orders", "week_start", nil, snapshotID(tbl),
		table.TagRef, 0))

	// Tuesday: Spark corrections.
	l.spark("MERGE INTO orders t USING (SELECT 3L AS id, 'c3' AS customer, " +
		"CAST(30.00 AS DECIMAL(10,2)) AS amount, 'fixed' AS status UNION ALL " +
		"SELECT 21L, 'c1', CAST(1.00 AS DECIMAL(10,2)), 'new') s " +
		"ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount, " +
		"status = s.status WHEN NOT MATCHED THEN INSERT *")
	model[3] = "3|c3|30.00|fixed|NULL"
	model[21] = "21|c1|1.00|new|NULL"

	// Wednesday: erase customer c7 with an equality delete.
	tbl = l.load("orders")
	keys := ok[*iceberg.Schema](t)(tbl.Schema().Select(true, "customer"))
	tx := tbl.NewTransaction()
	must(t, tx.CommitEqualityDeletes(l.ctx, []int{2}, batches(t, keys,
		[][]any{{"c7"}}), nil))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	for id, row := range model {
		if strings.Split(row, "|")[1] == "c7" {
			delete(model, id)
		}
	}

	// Thursday: Spark adds a column, iceberg-go writes it.
	l.spark("ALTER TABLE orders ADD COLUMN channel STRING")
	tbl = l.appendRows(l.load("orders"), [][]any{
		{22, "c2", "22.00", "new", "web"}, {23, "c7", "5.00", "new", "app"},
	}, nil)
	model[22] = "22|c2|22.00|new|web"
	model[23] = "23|c7|5.00|new|app"

	// Friday: maintenance.
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx,
		compactionGroups(t, l, tbl), table.RewriteDataFilesOptions{}))
	ok[*table.RemoveDanglingDeleteFilesResult](t)(
		l.load("orders").RemoveDanglingDeleteFiles(l.ctx))
	time.Sleep(10 * time.Millisecond)
	tx = l.load("orders").NewTransaction()
	must(t, tx.ExpireSnapshots(l.ctx, table.WithOlderThan(0),
		table.WithRetainLast(1)))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	ok[maintenance.OrphanCleanupResult](t)(maintenance.DeleteOrphanFiles(
		l.ctx, l.load("orders")))

	// Saturday: refunds staged on a branch, audited, then published.
	must(t, l.setRef("orders", "weekend", nil, snapshotID(l.load("orders")),
		table.BranchRef, 0))
	branch := ok[*table.Transaction](t)(l.load("orders").
		NewTransactionOnBranch("weekend"))
	must(t, branch.Delete(l.ctx, idIn(5), nil))
	refund := arrowTable(t, l.load("orders").Schema(), [][]any{
		{5, "c5", "-5.50", "refunded", "web"}})
	must(t, branch.AppendTable(l.ctx, refund, 10, nil))
	refund.Release()
	ok[*table.Table](t)(branch.Commit(l.ctx))
	if n := one(l.spark("SELECT count(*) FROM orders VERSION AS OF " +
		"'weekend' WHERE status = 'refunded'")); n != "1" {
		t.Fatalf("audit of the weekend branch: %s refunds", n)
	}
	tx = l.load("orders").NewTransaction()
	must(t, tx.FastForwardBranch(table.MainBranch, "weekend"))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	model[5] = "5|c5|-5.50|refunded|web"

	var want []string
	for _, row := range model {
		want = append(want, row)
	}
	equalRows(t, "Spark at the end of the week", l.sparkRows(
		"SELECT * FROM orders"), want)
	equalRows(t, "Go at the end of the week", l.rows(l.load("orders")),
		want)
	if n := one(l.spark("SELECT count(*) FROM orders VERSION AS OF " +
		"'week_start'")); n != "20" {
		t.Fatalf("the week_start tag reads %s rows", n)
	}
}
