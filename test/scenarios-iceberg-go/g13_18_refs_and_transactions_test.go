package scenarios

// G13-G18: transactions, branches, tags, write-audit-publish and time
// travel, with Spark checking every ref iceberg-go moves.

import (
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
)

func snapshotID(tbl *table.Table) int64 {
	return tbl.CurrentSnapshot().SnapshotID
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// setRef creates or moves a ref the only way iceberg-go allows: a raw
// catalog update guarded by a requirement on the ref's current value.
func (l *lakehouse) setRef(name, ref string, expect *int64, id int64,
	kind table.RefType, maxRefAgeMs int64) error {
	_, err := l.cat.UpdateTable(l.ctx, l.id(name),
		[]table.Requirement{table.AssertRefSnapshotID(ref, expect)},
		[]table.Update{table.NewSetSnapshotRefUpdate(ref, id, kind,
			maxRefAgeMs, 0, 0)})
	return err
}

// G13 (cases 156, 225, 254): one transaction is all or nothing, appends
// rebase, and a watermark job needs a pinned head to stay exactly-once.
func TestG13TransactionsAndWatermarks(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("jobs", idName())
	tx := tbl.NewTransaction()
	rows := arrowTable(t, tbl.Schema(), idRows(1, 3, "a"))
	must(t, tx.AppendTable(l.ctx, rows, 10, nil))
	rows.Release()
	must(t, tx.SetProperties(props("owner", "etl")))
	must(t, tx.UpdateSchema(true, false).AddColumn([]string{"extra"},
		iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
	if n := one(l.spark("SELECT count(*) FROM jobs")); n != "0" {
		t.Fatalf("Spark sees %s rows before Commit", n)
	}
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "all three changes landed together", l.sparkRows(
		"SELECT id, extra FROM jobs"), []string{"1|NULL", "2|NULL", "3|NULL"})
	if got := tbl.Properties()["owner"]; got != "etl" {
		t.Fatalf("owner property %q", got)
	}

	// A stale append rebases over Spark's append.
	stale := tbl
	l.spark("INSERT INTO jobs VALUES (10, 'spark', 1)")
	l.appendRows(stale, [][]any{{11, "go", 2}}, nil)
	if n := one(l.spark("SELECT count(*) FROM jobs")); n != "5" {
		t.Fatalf("stale append lost rows: %s", n)
	}

	// Two jobs read the watermark from the same base and both claim slot
	// 1. Like Java, appends and property updates rebase, so both land.
	tx1 := l.load("jobs").NewTransaction()
	tx2 := l.load("jobs").NewTransaction()
	for i, job := range []*table.Transaction{tx1, tx2} {
		at := arrowTable(t, tbl.Schema(), [][]any{{100 + i, "slot-1", nil}})
		must(t, job.AppendTable(l.ctx, at, 10, nil))
		at.Release()
		must(t, job.SetProperties(props("pipeline.watermark", "1")))
	}
	ok[*table.Table](t)(tx1.Commit(l.ctx))
	ok[*table.Table](t)(tx2.Commit(l.ctx))
	if n := one(l.spark("SELECT count(*) FROM jobs WHERE v = 'slot-1'")); n !=
		"2" {
		t.Fatalf("naive watermark: slot 1 landed %s times", n)
	}
	// Pinning the head makes the second claim fail instead.
	tx1 = l.load("jobs").NewTransaction()
	tx2 = l.load("jobs").NewTransaction()
	for i, job := range []*table.Transaction{tx1, tx2} {
		must(t, job.AssertRefSnapshotID(table.MainBranch))
		at := arrowTable(t, tbl.Schema(), [][]any{{200 + i, "slot-2", nil}})
		must(t, job.AppendTable(l.ctx, at, 10, nil))
		at.Release()
		must(t, job.SetProperties(props("pipeline.watermark", "2")))
	}
	ok[*table.Table](t)(tx1.Commit(l.ctx))
	if _, err := tx2.Commit(l.ctx); !retriable(err) {
		t.Fatalf("second pinned claim: %v", err)
	}
	if n := one(l.spark("SELECT count(*) FROM jobs WHERE v = 'slot-2'")); n !=
		"1" {
		t.Fatalf("pinned watermark: slot 2 landed %s times", n)
	}
}

// G14 (cases 130, 147, 215, 216): branches and tags shared with Spark.
func TestG14BranchesAndTagsWithSpark(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.appendRows(l.create("ledger", idName()), idRows(1, 3, "m"), nil)
	base := snapshotID(tbl)

	gap(t, "G14b", "Java's ManageSnapshots has createBranch, createTag, "+
		"removeBranch and removeTag; iceberg-go has no API for them, so "+
		"callers hand-build catalog updates and requirements", func() error {
		tx := reflect.TypeOf(tbl.NewTransaction())
		var missing []string
		for _, name := range []string{"CreateBranch", "CreateTag",
			"RemoveBranch", "RemoveTag"} {
			if _, found := tx.MethodByName(name); !found {
				missing = append(missing, name)
			}
		}
		return check(len(missing) == 0, "Transaction lacks %v", missing)
	})

	must(t, l.setRef("ledger", "audit", nil, base, table.BranchRef, 0))
	branch := ok[*table.Transaction](t)(l.load("ledger").
		NewTransactionOnBranch("audit"))
	at := arrowTable(t, tbl.Schema(), [][]any{{4, "go-on-audit"}})
	must(t, branch.AppendTable(l.ctx, at, 10, nil))
	at.Release()
	ok[*table.Table](t)(branch.Commit(l.ctx))
	l.spark("INSERT INTO db.ledger.branch_audit VALUES (5, 'spark-on-audit')")
	equalRows(t, "main untouched", l.sparkRows("SELECT id FROM ledger"),
		[]string{"1", "2", "3"})
	audit := ok[*table.Scan](t)(l.load("ledger").Scan().UseRef("audit"))
	got := arrowRows(t, ok[arrow.Table](t)(audit.ToArrowTable(l.ctx)), true)
	equalRows(t, "Go reads the branch Spark extended", got, l.sparkRows(
		"SELECT * FROM ledger VERSION AS OF 'audit'"))

	// Publish by fast-forward.
	tx := l.load("ledger").NewTransaction()
	must(t, tx.FastForwardBranch(table.MainBranch, "audit"))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "main fast-forwarded", l.sparkRows("SELECT id FROM ledger"),
		[]string{"1", "2", "3", "4", "5"})

	// A fast-forward staged before Spark moved main must not commit.
	stale := l.load("ledger")
	must(t, l.setRef("ledger", "audit2", nil, snapshotID(stale),
		table.BranchRef, 0))
	l.spark("INSERT INTO db.ledger.branch_audit2 VALUES (6, 'x')")
	stale = l.load("ledger")
	tx = stale.NewTransaction()
	must(t, tx.FastForwardBranch(table.MainBranch, "audit2"))
	l.spark("INSERT INTO ledger VALUES (7, 'main-moved')")
	if _, err := tx.Commit(l.ctx); err == nil {
		t.Fatalf("fast-forward over a moved main committed: main is now %q",
			l.sparkRows("SELECT id FROM ledger"))
	}

	// Racing tag creation: Spark first, then iceberg-go must be refused.
	l.spark("ALTER TABLE ledger CREATE TAG release")
	err := l.setRef("ledger", "release", nil, base, table.TagRef, 0)
	if err == nil {
		t.Fatal("iceberg-go silently replaced Spark's tag")
	}

	// Ref retention: an expired branch and tag go away on expiry, while
	// the snapshot a live tag holds stays readable.
	head := snapshotID(l.load("ledger"))
	must(t, l.setRef("ledger", "short_branch", nil, base, table.BranchRef, 1))
	must(t, l.setRef("ledger", "short_tag", nil, base, table.TagRef, 1))
	must(t, l.setRef("ledger", "keep", nil, base, table.TagRef, 0))
	time.Sleep(20 * time.Millisecond)
	tx = l.load("ledger").NewTransaction()
	must(t, tx.ExpireSnapshots(l.ctx, table.WithOlderThan(0),
		table.WithRetainLast(1)))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	refs := l.sparkRows("SELECT name FROM db.ledger.refs")
	for _, gone := range []string{"short_branch", "short_tag"} {
		if slices.Contains(refs, gone) {
			t.Errorf("ref %s outlived max-ref-age-ms: %q", gone, refs)
		}
	}
	equalRows(t, "tag keeps its snapshot", l.sparkRows(
		"SELECT id FROM ledger VERSION AS OF 'keep'"), []string{"1", "2", "3"})
	if snapshotID(l.load("ledger")) != head {
		t.Fatal("expiry moved main")
	}
}

// G15 (cases 233, 06): Spark stages with wap.id or wap.branch, iceberg-go
// audits and publishes.
func TestG15WriteAuditPublish(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	l.appendRows(l.create("daily", idName(), catalog.WithProperties(
		props("write.wap.enabled", "true"))), idRows(1, 2, "live"), nil)
	l.sparkConf(map[string]string{"spark.wap.id": "job-7"},
		"INSERT INTO daily VALUES (3, 'staged')")
	if n := one(l.spark("SELECT count(*) FROM daily")); n != "2" {
		t.Fatalf("a wap.id write reached main: %s rows", n)
	}
	tbl := l.load("daily")
	var staged int64
	for _, snap := range tbl.Metadata().Snapshots() {
		if snap.Summary.Properties["wap.id"] == "job-7" {
			staged = snap.SnapshotID
		}
	}
	if staged == 0 {
		t.Fatal("iceberg-go cannot find the staged wap.id snapshot")
	}
	scan := tbl.Scan(table.WithSnapshotID(staged))
	audited := arrowRows(t, ok[arrow.Table](t)(scan.ToArrowTable(l.ctx)), true)
	equalRows(t, "audit the staged snapshot", audited,
		[]string{"1|live1", "2|live2", "3|staged"})
	// Nothing landed on main since staging: like Java, publishing
	// fast-forwards main to the staged snapshot itself.
	tx := tbl.NewTransaction()
	must(t, tx.CherryPickSnapshot(l.ctx, staged, nil))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "published", l.sparkRows("SELECT * FROM daily"), audited)
	if snapshotID(tbl) != staged {
		t.Errorf("fast-forward publish made a new snapshot %d",
			snapshotID(tbl))
	}

	// Main moved: publishing makes a new snapshot that records the wap.id.
	l.sparkConf(map[string]string{"spark.wap.id": "job-8"},
		"INSERT INTO daily VALUES (8, 'staged-8')")
	l.spark("INSERT INTO daily VALUES (9, 'direct')")
	tbl = l.load("daily")
	for _, snap := range tbl.Metadata().Snapshots() {
		if snap.Summary.Properties["wap.id"] == "job-8" {
			staged = snap.SnapshotID
		}
	}
	tx = tbl.NewTransaction()
	must(t, tx.CherryPickSnapshot(l.ctx, staged, nil))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	summary := tbl.CurrentSnapshot().Summary.Properties
	if summary["published-wap-id"] != "job-8" ||
		summary["source-snapshot-id"] != itoa(staged) {
		t.Errorf("cherry-pick summary %v", summary)
	}
	equalRows(t, "both writes on main", l.sparkRows("SELECT id FROM daily"),
		[]string{"1", "2", "3", "8", "9"})
	for _, again := range []string{"job-7", "job-8"} {
		var id int64
		for _, snap := range tbl.Metadata().Snapshots() {
			if snap.Summary.Properties["wap.id"] == again {
				id = snap.SnapshotID
			}
		}
		tx = l.load("daily").NewTransaction()
		err := tx.CherryPickSnapshot(l.ctx, id, nil)
		if err == nil {
			_, err = tx.Commit(l.ctx)
		}
		if err == nil {
			t.Errorf("wap.id %s published twice: %q", again,
				l.sparkRows("SELECT id FROM daily"))
		}
	}

	// Branch-based WAP.
	must(t, l.setRef("daily", "etl_run", nil, snapshotID(l.load("daily")),
		table.BranchRef, 0))
	l.sparkConf(map[string]string{"spark.wap.branch": "etl_run"},
		"INSERT INTO daily VALUES (4, 'branch-staged')")
	tbl = l.load("daily")
	scanBranch := ok[*table.Scan](t)(tbl.Scan().UseRef("etl_run"))
	if n := ok[arrow.Table](t)(scanBranch.ToArrowTable(l.ctx)).NumRows(); n !=
		6 {
		t.Fatalf("branch holds %d rows", n)
	}
	tx = tbl.NewTransaction()
	must(t, tx.FastForwardBranch(table.MainBranch, "etl_run"))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	if n := one(l.spark("SELECT count(*) FROM daily")); n != "6" {
		t.Fatalf("published branch: %s rows", n)
	}
}

// G16 (cases 124, 138, 208, 229): rollback and time travel agree with
// Java, including timestamps after a rollback.
func TestG16RollbackAndTimeTravel(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("prices", idName())
	var snaps []int64
	var stamps []int64
	for i := 1; i <= 3; i++ {
		tbl = l.appendRows(tbl, idRows(i, i, "s"), nil)
		snaps = append(snaps, snapshotID(tbl))
		stamps = append(stamps, tbl.CurrentSnapshot().TimestampMs)
		time.Sleep(30 * time.Millisecond)
	}
	asOf := func(ms int64) []string {
		return l.sparkRows("SELECT id FROM prices TIMESTAMP AS OF " +
			"timestamp_millis(" + itoa(ms) + ")")
	}
	goAsOf := func(ms int64) []string {
		return l.rows(l.load("prices"), table.WithSnapshotAsOf(ms),
			table.WithSelectedFields("id"))
	}
	equalRows(t, "VERSION AS OF", l.rows(tbl, table.WithSnapshotID(snaps[1]),
		table.WithSelectedFields("id")), l.sparkRows(
		"SELECT id FROM prices VERSION AS OF "+itoa(snaps[1])))
	equalRows(t, "TIMESTAMP AS OF", goAsOf(stamps[1]+5), asOf(stamps[1]+5))

	// A bad deploy: roll back to s1 and keep writing.
	tx := tbl.NewTransaction()
	must(t, tx.RollbackToSnapshot(snaps[0]))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	time.Sleep(30 * time.Millisecond)
	tbl = l.appendRows(tbl, idRows(4, 4, "s"), nil)
	equalRows(t, "after rollback", l.sparkRows("SELECT id FROM prices"),
		[]string{"1", "4"})
	// Java resolves timestamps through the snapshot log: just after s3
	// committed, the table was at s3.
	equalRows(t, "as of a time before the rollback", goAsOf(stamps[2]+5),
		asOf(stamps[2]+5))
	// Rolling back to a snapshot that is no longer an ancestor fails.
	tx = tbl.NewTransaction()
	err := tx.RollbackToSnapshot(snaps[2])
	if err == nil {
		_, err = tx.Commit(l.ctx)
	}
	if err == nil {
		t.Fatal("rollback to a non-ancestor snapshot was accepted")
	}
	// Rollback to time walks ancestry: before s4 means s1.
	tx = l.load("prices").NewTransaction()
	must(t, tx.RollbackToTime(tbl.CurrentSnapshot().TimestampMs))
	ok[*table.Table](t)(tx.Commit(l.ctx))
	equalRows(t, "rollback to time", l.sparkRows("SELECT id FROM prices"),
		[]string{"1"})
}

// G17 (case 10): a multi-table commit is atomic on Polaris.
func TestG17MultiTableTransaction(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	orders := l.create("orders", idName())
	ledger := l.create("ledger", idName())
	commit := func(o, g *table.Table, pin bool, rows [][]any) error {
		multi := ok[*catalog.MultiTableTransaction](t)(
			catalog.NewMultiTableTransaction(l.cat))
		for _, tbl := range []*table.Table{o, g} {
			tx := tbl.NewTransaction()
			if pin {
				if err := tx.AssertRefSnapshotID(table.MainBranch); err != nil {
					return err
				}
			}
			at := arrowTable(t, tbl.Schema(), rows)
			if err := tx.AppendTable(l.ctx, at, 10, nil); err != nil {
				return err
			}
			at.Release()
			if err := multi.AddTransaction(tx); err != nil {
				return err
			}
		}
		return multi.Commit(l.ctx)
	}
	must(t, commit(orders, ledger, false, [][]any{{1, "first"}}))
	equalRows(t, "both tables", l.sparkRows("SELECT 'o', * FROM orders "+
		"UNION ALL SELECT 'l', * FROM ledger"),
		[]string{"l|1|first", "o|1|first"})

	staleLedger := l.load("ledger")
	freshOrders := l.load("orders")
	l.spark("INSERT INTO ledger VALUES (99, 'spark')")
	err := commit(freshOrders, staleLedger, true, [][]any{{2, "second"}})
	if err == nil {
		t.Fatal("a pinned multi-table commit over a moved table succeeded")
	}
	equalRows(t, "orders unchanged after the failed multi-table commit",
		l.sparkRows("SELECT id FROM orders"), []string{"1"})
}

// G18 (case 278): a table as a work queue with one tag per consumer.
func TestG18QueueWithTagCursors(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.appendRows(l.create("queue", idName()), idRows(1, 3, "job"), nil)
	must(t, l.setRef("queue", "consumer_a", nil, snapshotID(tbl),
		table.TagRef, 0))
	for i := 4; i <= 9; i += 3 {
		tbl = l.appendRows(tbl, idRows(i, i+2, "job"), nil)
	}
	// Compaction must not hand the same jobs out again.
	cfg := compaction.DefaultConfig()
	cfg.RewriteAll = true
	plan := ok[compaction.Plan](t)(compaction.Analyze(l.ctx, tbl, cfg))
	var groups []table.CompactionTaskGroup
	for _, g := range plan.Groups {
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey: g.PartitionKey, Tasks: g.Tasks,
			TotalSizeBytes: g.TotalSizeBytes})
	}
	ok[*table.RewriteResult](t)(tbl.RewriteDataFiles(l.ctx, groups,
		table.RewriteDataFilesOptions{}))

	pending := func(cursor int64) ([]string, int64) {
		head := l.load("queue")
		// Java also refuses an exclusive scan from the head to itself.
		if cursor == snapshotID(head) {
			return nil, cursor
		}
		tasks := ok[[]table.FileScanTask](t)(head.NewIncrementalAppendScan().
			FromSnapshotExclusive(cursor).ToSnapshot(snapshotID(head)).
			PlanFiles(l.ctx))
		_, records, err := head.Scan().ReadTasks(l.ctx, tasks)
		must(t, err)
		var out []string
		for rec, err := range records {
			must(t, err)
			for row := 0; row < int(rec.NumRows()); row++ {
				out = append(out, arrowCell(rec.Column(0), row))
			}
			rec.Release()
		}
		slices.Sort(out)
		return out, snapshotID(head)
	}
	cursor := l.load("queue").SnapshotByName("consumer_a").SnapshotID
	jobs, head := pending(cursor)
	equalRows(t, "new jobs once, compaction skipped", jobs,
		[]string{"4", "5", "6", "7", "8", "9"})

	// Two workers race to advance the cursor; one must lose.
	var wins, losses int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := l.setRef("queue", "consumer_a", &cursor, head,
				table.TagRef, 0)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else {
				losses++
			}
		}()
	}
	wg.Wait()
	if wins != 1 || losses != 1 {
		t.Fatalf("cursor CAS: %d wins, %d losses", wins, losses)
	}
	jobs, _ = pending(head)
	if len(jobs) != 0 {
		t.Fatalf("drained queue still yields %q", jobs)
	}
	if n := one(l.spark("SELECT count(*) FROM queue VERSION AS OF " +
		"'consumer_a'")); n != "9" {
		t.Fatalf("Spark reads %s jobs at the cursor", n)
	}
}
