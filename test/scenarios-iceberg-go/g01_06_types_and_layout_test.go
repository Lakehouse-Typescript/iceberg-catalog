package scenarios

// G01-G06: what iceberg-go writes must read back exactly in Spark (Iceberg
// Java), and what Spark writes must read back exactly in iceberg-go.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

func dec(t testing.TB, p, s int) iceberg.DecimalType {
	return ok[iceberg.DecimalType](t)(iceberg.DecimalTypeOf(p, s))
}

func pf(source, id int, name string,
	tr iceberg.Transform) iceberg.PartitionField {
	return iceberg.PartitionField{
		SourceIDs: []int{source}, FieldID: id, Name: name, Transform: tr,
	}
}

// G01 (cases 121, 157-159): every partition transform puts a row in the
// same partition Java does, including negative numbers, multi-byte
// strings, decimals, dates before 1970 and the int64 extremes.
func TestG01PartitionTransformsMatchJava(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "n", iceberg.PrimitiveTypes.Int32, false),
		field(3, "name", iceberg.PrimitiveTypes.String, false),
		field(4, "amount", dec(t, 10, 2), false),
		field(5, "price", dec(t, 9, 2), false),
		field(6, "d", iceberg.PrimitiveTypes.Date, false),
		field(7, "ts", iceberg.PrimitiveTypes.Timestamp, false),
		field(8, "tstz", iceberg.PrimitiveTypes.TimestampTz, false),
		field(9, "u", iceberg.PrimitiveTypes.UUID, false),
	)
	spec := iceberg.NewPartitionSpec(
		pf(1, 1000, "id_bucket", iceberg.BucketTransform{NumBuckets: 16}),
		pf(2, 1001, "n_trunc", iceberg.TruncateTransform{Width: 10}),
		pf(3, 1002, "name_trunc", iceberg.TruncateTransform{Width: 3}),
		pf(4, 1003, "amount_bucket", iceberg.BucketTransform{NumBuckets: 7}),
		pf(5, 1004, "price_trunc", iceberg.TruncateTransform{Width: 50}),
		pf(6, 1005, "d_month", iceberg.MonthTransform{}),
		pf(7, 1006, "ts_day", iceberg.DayTransform{}),
		pf(8, 1007, "tstz_hour", iceberg.HourTransform{}),
		pf(9, 1008, "u_bucket", iceberg.BucketTransform{NumBuckets: 5}),
	)
	byGo := l.create("by_go", sc, catalog.WithPartitionSpec(&spec))
	l.create("by_spark", sc, catalog.WithPartitionSpec(&spec))
	type row struct {
		id                  int64
		n                   int32
		name, amount, price string
		d, ts, tstz, u      string
	}
	rows := []row{
		{0, 0, "", "0.00", "0.00", "1970-01-01", "1970-01-01T00:00:00",
			"1970-01-01T00:00:00Z", "00000000-0000-0000-0000-000000000000"},
		{-1, -1, "tricky", "-0.01", "-0.01", "1969-12-31",
			"1969-12-31T23:59:59.999999", "1969-12-31T23:59:59.999999Z",
			"f79c3e09-677c-4bbd-a479-3f349cb785e7"},
		{math.MaxInt64, math.MaxInt32, "abcdef", "12345678.90",
			"-1234567.89", "0001-01-01", "2024-02-29T23:59:59",
			"2024-03-10T02:30:00Z", "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		{math.MinInt64, math.MinInt32, "ab", "-99999999.99", "1.99",
			"9999-12-31", "9999-12-31T23:59:59.999999",
			"2000-01-01T00:00:00Z", "0f0e0d0c-0b0a-0908-0706-050403020100"},
		{42, -15, "XYZ-12", "100.00", "-0.50", "1900-02-28",
			"1600-06-15T12:00:00", "1969-01-01T00:59:59Z",
			"123e4567-e89b-12d3-a456-426614174000"},
	}
	var values [][]any
	var literals []string
	for _, r := range rows {
		values = append(values, []any{r.id, r.n, r.name, r.amount, r.price,
			r.d, r.ts, r.tstz, uuid.MustParse(r.u)})
		literals = append(literals, fmt.Sprintf(
			"(%dL, %d, '%s', CAST('%s' AS DECIMAL(10,2)), "+
				"CAST('%s' AS DECIMAL(9,2)), DATE '%s', TIMESTAMP_NTZ '%s', "+
				"TIMESTAMP '%s', '%s')",
			r.id, r.n, r.name, r.amount, r.price, r.d,
			strings.Replace(r.ts, "T", " ", 1),
			strings.TrimSuffix(strings.Replace(r.tstz, "T", " ", 1), "Z"),
			r.u))
	}
	// MinInt64 has no BIGINT literal form in Spark.
	literals[3] = strings.Replace(literals[3],
		fmt.Sprintf("%dL", int64(math.MinInt64)),
		"CAST('-9223372036854775808' AS BIGINT)", 1)
	l.appendRows(byGo, values, nil)
	l.spark("INSERT INTO by_spark VALUES " + strings.Join(literals, ", "))

	partitions := func(name string) []string {
		return l.sparkRows("SELECT partition, record_count FROM db." +
			name + ".partitions")
	}
	equalRows(t, "partition tuples", partitions("by_go"),
		partitions("by_spark"))

	// Java prunes with its own transforms: rows in the wrong partition
	// would vanish from these filtered reads.
	for _, filter := range []string{
		"id = -1", "id = 9223372036854775807", "n = -15",
		"name = 'tricky'", "name = 'abcdef'",
		"amount = -0.01", "price = -0.50", "d = DATE '0001-01-01'",
		"ts = TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'",
		"tstz = TIMESTAMP '1969-01-01 00:59:59'",
		"u = 'f79c3e09-677c-4bbd-a479-3f349cb785e7'",
	} {
		if got := one(l.spark("SELECT count(*) FROM by_go WHERE " +
			filter)); got != "1" {
			t.Errorf("Spark finds %s rows of the Go table for %s", got, filter)
		}
	}
	// And iceberg-go prunes Java-written partitions correctly.
	bySpark := l.load("by_spark")
	for _, filter := range []iceberg.BooleanExpression{
		iceberg.EqualTo(iceberg.Reference("id"), int64(-1)),
		iceberg.EqualTo(iceberg.Reference("n"), int32(-15)),
		iceberg.EqualTo(iceberg.Reference("name"), "tricky"),
		iceberg.EqualTo(iceberg.Reference("name"), "ab"),
	} {
		got := l.rows(bySpark, table.WithRowFilter(filter),
			table.WithSelectedFields("id"))
		if len(got) != 1 {
			t.Errorf("iceberg-go finds %v in the Spark table for %s",
				got, filter)
		}
	}

	// Partition values that need escaping in a path. Both engines agree
	// on the partition values; the files are another matter.
	names := []string{"日本語テキスト", "a😀bc", "ÅÄÖé", "a b", "100%", "x/y"}
	nameSpec := iceberg.NewPartitionSpec(pf(2, 1000, "name_trunc",
		iceberg.TruncateTransform{Width: 3}))
	nameSchema := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int32, true),
		field(2, "name", iceberg.PrimitiveTypes.String, false),
	)
	uniGo := l.create("uni_go", nameSchema,
		catalog.WithPartitionSpec(&nameSpec))
	l.create("uni_spark", nameSchema,
		catalog.WithPartitionSpec(&nameSpec))
	var uniRows [][]any
	var uniLiterals []string
	for i, name := range names {
		uniRows = append(uniRows, []any{i, name})
		uniLiterals = append(uniLiterals, fmt.Sprintf("(%d, '%s')", i, name))
	}
	l.appendRows(uniGo, uniRows, nil)
	l.spark("INSERT INTO uni_spark VALUES " + strings.Join(uniLiterals, ", "))
	equalRows(t, "escaped partition tuples", partitions("uni_go"),
		partitions("uni_spark"))
	wantNames := l.sparkRows("SELECT * FROM uni_spark")
	gap(t, "G01b", "a partition value that needs escaping (non-ASCII, "+
		"space, %) is written to an unescaped folder while the manifest "+
		"records the escaped path, so Java cannot open the file",
		func() error {
			result, err := l.sparkTry("SELECT * FROM uni_go")
			if err != nil {
				return err
			}
			return sameRows("Spark reads Go's escaped partitions",
				joinRows(result.Rows, true), wantNames)
		})
	gap(t, "G01c", "iceberg-go reads files Java wrote under escaped "+
		"partition folders", func() error {
		return try(func() error {
			result, err := l.load("uni_spark").Scan().ToArrowTable(l.ctx)
			if err != nil {
				return err
			}
			defer result.Release()
			return sameRows("Go reads Spark's escaped partitions",
				arrowRows(t, result, true), wantNames)
		})
	})
}

// G02 (cases 135, 180, 236-238): extreme values cross in both directions.
func TestG02TypeExtremesRoundTrip(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	sc := schema(
		field(1, "k", iceberg.PrimitiveTypes.Int32, true),
		field(2, "i", iceberg.PrimitiveTypes.Int32, false),
		field(3, "l", iceberg.PrimitiveTypes.Int64, false),
		field(4, "f", iceberg.PrimitiveTypes.Float32, false),
		field(5, "dbl", iceberg.PrimitiveTypes.Float64, false),
		field(6, "dec", dec(t, 38, 9), false),
		field(7, "d", iceberg.PrimitiveTypes.Date, false),
		field(8, "ts", iceberg.PrimitiveTypes.Timestamp, false),
		field(9, "tstz", iceberg.PrimitiveTypes.TimestampTz, false),
		field(10, "s", iceberg.PrimitiveTypes.String, false),
		field(11, "bin", iceberg.PrimitiveTypes.Binary, false),
		field(12, "fx", ok[iceberg.FixedType](t)(iceberg.FixedTypeOf(4)),
			false),
		field(13, "u", iceberg.PrimitiveTypes.UUID, false),
		field(14, "b", iceberg.PrimitiveTypes.Bool, false),
	)
	extremes := l.create("extremes", sc)
	maxDec := "99999999999999999999999999999.999999999"
	rows := [][]any{
		{1, int32(math.MaxInt32), int64(math.MaxInt64), math.MaxFloat32,
			math.MaxFloat64, maxDec, "9999-12-31",
			"9999-12-31T23:59:59.999999", "9999-12-31T23:59:59.999999Z",
			"😀\x00end ", []byte{0, 255}, []byte{0, 0, 0, 0},
			uuid.Max, true},
		{2, int32(math.MinInt32), int64(math.MinInt64),
			-math.MaxFloat32, math.NaN(), "-" + maxDec, "0001-01-01",
			"0001-01-01T00:00:00", "1969-12-31T23:59:59.999999Z", "",
			[]byte{}, []byte{1, 2, 3, 4}, uuid.Nil, false},
		{3, 0, 0, math.Copysign(0, -1), math.Inf(-1), "0.000000001",
			"1970-01-01", "1969-12-31T23:59:59.999999",
			"1970-01-01T00:00:00.000001Z", " leading and trailing ",
			[]byte("\x00"), []byte{255, 255, 255, 255},
			uuid.MustParse("01234567-89ab-cdef-0123-456789abcdef"), nil},
		{4, nil, nil, math.SmallestNonzeroFloat32, math.Inf(1), nil, nil,
			nil, nil, nil, nil, nil, nil, nil},
	}
	extremes = l.appendRows(extremes, rows, nil)
	fromGo := l.rows(extremes)
	equalRows(t, "Spark reads what iceberg-go wrote",
		l.sparkRows("SELECT * FROM extremes"), fromGo)

	// Spark copies the rows into a second table; iceberg-go must read
	// Java's encoding back to the same values.
	l.create("copied", sc)
	l.spark("INSERT INTO copied SELECT * FROM extremes")
	equalRows(t, "iceberg-go reads what Spark wrote",
		l.rows(l.load("copied")), fromGo)

	gap(t, "G02b", "strings must be valid UTF-8; Java never writes "+
		"invalid sequences, so iceberg-go should refuse them", func() error {
		bad := l.create("bad_utf8", schema(
			field(1, "s", iceberg.PrimitiveTypes.String, false)))
		at := arrowTable(t, bad.Schema(), [][]any{{"ok\xff\xfe"}})
		defer at.Release()
		_, err := bad.AppendTable(l.ctx, at, 10, nil)
		if err != nil {
			return nil
		}
		read := l.sparkRows("SELECT hex(s) FROM bad_utf8")
		return fmt.Errorf("append accepted invalid UTF-8; Spark reads %v",
			read)
	})
}

// G03 (cases 144, 163): nested structs, lists and maps, then nested
// evolution from both engines.
func TestG03NestedColumnsAndNestedEvolution(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	str := iceberg.PrimitiveTypes.String
	sc := schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "profile", iceberg.NewStructType(
			field(3, "name", str, false),
			field(4, "tags", iceberg.NewListType(5, str, false), false),
			field(6, "address", iceberg.NewStructType(
				field(7, "city", str, false),
				field(8, "zip", iceberg.PrimitiveTypes.Int32, false),
			), false),
		), false),
		field(9, "events", iceberg.NewListType(10, iceberg.NewStructType(
			field(11, "kind", str, true),
			field(12, "attrs", iceberg.NewMapType(13, str, 14, str, false),
				false),
		), true), false),
		field(15, "scores", iceberg.NewMapType(16, str, 17,
			iceberg.NewListType(18, iceberg.PrimitiveTypes.Int32, false),
			false), false),
	)
	tbl := l.create("people", sc)
	tbl = l.appendRows(tbl, [][]any{
		{1, map[string]any{
			"name": "Ada", "tags": []any{"a", nil, "c"},
			"address": map[string]any{"city": "London", "zip": 1},
		}, []any{
			map[string]any{"kind": "login", "attrs": [][2]any{{"ip", "::1"}}},
			map[string]any{"kind": "logout", "attrs": [][2]any{}},
		}, [][2]any{{"math", []any{1, 2}}, {"art", []any{}}}},
		{2, map[string]any{"name": nil, "tags": []any{}, "address": nil},
			[]any{}, [][2]any{{"none", nil}}},
		{3, nil, nil, nil},
	}, nil)
	query := "SELECT id, profile, events, scores FROM people"
	equalRows(t, "Spark reads nested rows", l.sparkRows(query), l.rows(tbl))

	// iceberg-go evolves nested fields.
	tx := tbl.NewTransaction()
	update := tx.UpdateSchema(true, false)
	update.AddColumn([]string{"profile", "address", "country"}, str, "",
		false, nil)
	update.RenameColumn([]string{"profile", "name"}, "full_name")
	update.AddColumn([]string{"events", "element", "severity"},
		iceberg.PrimitiveTypes.Int32, "", false, nil)
	update.UpdateColumn([]string{"profile", "address", "zip"},
		table.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{
			Val: iceberg.PrimitiveTypes.Int64, Valid: true}})
	must(t, update.Commit())
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	l.spark("INSERT INTO people VALUES (4, named_struct('full_name', " +
		"'Bo', 'tags', array('x'), 'address', named_struct('city', " +
		"'Oslo', 'zip', 4000000000L, 'country', 'NO')), array(" +
		"named_struct('kind', 'buy', 'attrs', map('sku', '9'), " +
		"'severity', 2)), map('x', array(7)))")
	want := []string{
		"1|{full_name: Ada, tags: [a, NULL, c], address: {city: London, " +
			"zip: 1, country: NULL}}|[{kind: login, attrs: {ip -> ::1}, " +
			"severity: NULL}, {kind: logout, attrs: {}, severity: NULL}]|" +
			"{art -> [], math -> [1, 2]}",
		"2|{full_name: NULL, tags: [], address: NULL}|[]|{none -> NULL}",
		"3|NULL|NULL|NULL",
		"4|{full_name: Bo, tags: [x], address: {city: Oslo, zip: " +
			"4000000000, country: NO}}|[{kind: buy, attrs: {sku -> 9}, " +
			"severity: 2}]|{x -> [7]}",
	}
	equalRows(t, "Spark after Go evolution", l.sparkRows(query), want)
	equalRows(t, "Go after Go evolution", l.rows(l.load("people")), want)

	// Spark evolves; iceberg-go must map old files by field ID.
	l.spark("ALTER TABLE people RENAME COLUMN events.element.kind TO action")
	l.spark("ALTER TABLE people ADD COLUMN profile.address.unit STRING")
	l.spark("ALTER TABLE people DROP COLUMN profile.tags")
	got := l.rows(l.load("people"), table.WithSelectedFields("id",
		"profile", "events"))
	equalRows(t, "Go after Spark evolution", got, l.sparkRows(
		"SELECT id, profile, events FROM people"))
	if !strings.Contains(strings.Join(got, "\n"),
		"{action: buy, attrs: {sku -> 9}, severity: 2}") {
		t.Fatalf("renamed nested field lost its data: %q", got)
	}
}

// G04 (cases 164-166): promotions, renames, reorders, drops and re-adds.
func TestG04SchemaEvolutionAcrossEngines(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	str := iceberg.PrimitiveTypes.String
	tbl := l.create("orders", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int32, true),
		field(2, "qty", iceberg.PrimitiveTypes.Int32, false),
		field(3, "price", iceberg.PrimitiveTypes.Float32, false),
		field(4, "amt", dec(t, 9, 2), false),
		field(5, "note", str, false),
		field(6, "legacy", str, false),
	))
	tbl = l.appendRows(tbl, [][]any{
		{1, 10, 1.5, "1.10", "first", "old-1"},
		{2, nil, nil, "-2.20", nil, "old-2"},
	}, nil)

	tx := tbl.NewTransaction()
	update := tx.UpdateSchema(true, false)
	update.UpdateColumn([]string{"qty"}, table.ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{
			Val: iceberg.PrimitiveTypes.Int64, Valid: true}})
	update.UpdateColumn([]string{"price"}, table.ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{
			Val: iceberg.PrimitiveTypes.Float64, Valid: true}})
	update.UpdateColumn([]string{"amt"}, table.ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{Val: dec(t, 18, 2),
			Valid: true}})
	update.RenameColumn([]string{"note"}, "comment")
	// Like Java, a move in the same update names the column as it was.
	update.MoveFirst([]string{"note"})
	update.DeleteColumn([]string{"legacy"})
	update.SetIdentifierField([][]string{{"id"}})
	must(t, update.Commit())
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	tbl = l.appendRows(tbl, [][]any{
		{"second", 3, int64(5_000_000_000), 2.25, "1234567890123.45"},
	}, nil)
	// Re-adding `legacy` makes a new column: old values must not return.
	tx = tbl.NewTransaction()
	must(t, tx.UpdateSchema(true, false).AddColumn([]string{"legacy"}, str,
		"", false, nil).Commit())
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))

	want := []string{
		"NULL|2|NULL|NULL|-2.20|NULL",
		"first|1|10|1.5|1.10|NULL",
		"second|3|5000000000|2.25|1234567890123.45|NULL",
	}
	equalRows(t, "iceberg-go", l.rows(tbl), want)
	equalRows(t, "Spark", l.sparkRows("SELECT * FROM orders"), want)
	if got := l.sparkRows("SHOW TBLPROPERTIES orders " +
		"('identifier-fields')"); len(got) > 0 &&
		!strings.Contains(got[0], "id") {
		t.Logf("identifier fields as Spark shows them: %q", got)
	}
	if ids := tbl.Schema().IdentifierFieldIDs(); len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("identifier fields %v", ids)
	}

	// Narrowing and dropping an identifier column must be refused.
	tx = tbl.NewTransaction()
	err := tx.UpdateSchema(true, false).UpdateColumn([]string{"qty"},
		table.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{
			Val: iceberg.PrimitiveTypes.Int32, Valid: true}}).Commit()
	if err == nil {
		t.Fatal("long -> int narrowing was accepted")
	}
	tx = tbl.NewTransaction()
	if err := tx.UpdateSchema(true, false).DeleteColumn(
		[]string{"id"}).Commit(); err == nil {
		t.Fatal("dropping the identifier column was accepted")
	}

	// Spark drops and re-adds a column; iceberg-go must not resurrect it.
	l.spark("ALTER TABLE orders DROP COLUMN comment")
	l.spark("ALTER TABLE orders ADD COLUMN comment STRING")
	l.spark("INSERT INTO orders VALUES (4, 1, 1.0, 1.00, NULL, 'new')")
	equalRows(t, "Go after Spark drop and re-add",
		l.rows(l.load("orders"), table.WithSelectedFields("id", "comment")),
		[]string{"1|NULL", "2|NULL", "3|NULL", "4|new"})
}

// G05 (cases 136, 148, 274): upgrading to v3 under writes keeps row
// lineage consistent between iceberg-go and Java, and column defaults
// fill old rows in both engines.
func TestG05V3UpgradeLineageAndDefaults(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	tbl := l.create("events", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "v", iceberg.PrimitiveTypes.String, false),
	), catalog.WithProperties(props("format-version", "2",
		"write.delete.mode", "copy-on-write")))
	tbl = l.appendRows(tbl, [][]any{{1, "a"}, {2, "b"}}, nil)
	tx := tbl.NewTransaction()
	must(t, tx.UpgradeFormatVersion(3))
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	tbl = l.appendRows(tbl, [][]any{{3, "c"}, {4, "d"}}, nil)
	l.spark("INSERT INTO events VALUES (5, 'e')")
	tbl = l.load("events")

	lineage := "SELECT id, _row_id, _last_updated_sequence_number " +
		"FROM events"
	before := l.sparkRows(lineage)
	goLineage := l.rows(tbl, table.WithRowLineage(),
		table.WithSelectedFields("id", "_row_id",
			"_last_updated_sequence_number"))
	equalRows(t, "row lineage agrees", goLineage, before)
	for _, line := range before {
		if strings.Contains(line, "NULL") {
			t.Fatalf("Java assigns row IDs to every row after the first "+
				"v3 commit: %q", before)
		}
	}

	// A copy-on-write delete in iceberg-go must keep surviving row IDs.
	tbl = ok[*table.Table](t)(tbl.Delete(l.ctx,
		iceberg.EqualTo(iceberg.Reference("id"), int64(3)), nil))
	after := l.sparkRows("SELECT id, _row_id FROM events")
	var kept []string
	for _, line := range before {
		parts := strings.Split(line, "|")
		if parts[0] != "3" {
			kept = append(kept, parts[0]+"|"+parts[1])
		}
	}
	equalRows(t, "a Go copy-on-write delete keeps the row IDs it rewrites",
		after, kept)

	// Defaults: old rows read the initial default in both engines.
	tx = tbl.NewTransaction()
	must(t, tx.UpdateSchema(true, false).AddColumn([]string{"region"},
		iceberg.PrimitiveTypes.String, "", false,
		iceberg.NewLiteral("eu")).Commit())
	tbl = ok[*table.Table](t)(tx.Commit(l.ctx))
	tbl = l.appendRows(tbl, [][]any{{6, "f", "us"}}, nil)
	want := []string{"1|eu", "2|eu", "4|eu", "5|eu", "6|us"}
	equalRows(t, "Go reads defaults", l.rows(tbl,
		table.WithSelectedFields("id", "region")), want)
	equalRows(t, "Spark reads Go's default", l.sparkRows(
		"SELECT id, region FROM events"), want)
	l.spark("INSERT INTO events (id, v) VALUES (7, 'g')")
	equalRows(t, "Spark applies the write default", l.rows(
		l.load("events"), table.WithRowFilter(iceberg.EqualTo(
			iceberg.Reference("id"), int64(7))),
		table.WithSelectedFields("id", "region")), []string{"7|eu"})
}

// G06 (cases 161, 162, 231, 232): iceberg-go honors the write properties
// a Spark team sets on its tables.
func TestG06WriterHonorsTableProperties(t *testing.T) {
	t.Parallel()
	l := newLakehouse(t)
	custom := "file://" + l.warehouse + "/db/metrics/custom-data"
	tbl := l.create("metrics", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true),
		field(2, "payload", iceberg.PrimitiveTypes.String, false),
	), catalog.WithProperties(props(
		"write.target-file-size-bytes", "262144",
		"write.parquet.compression-codec", "gzip",
		"write.data.path", custom,
		"commit.manifest-merge.enabled", "true",
		"commit.manifest.min-count-to-merge", "3",
		"write.parquet.row-group-limit", "2000",
	)))
	var rows [][]any
	for i := 0; i < 40_000; i++ {
		sum := sha256.Sum256([]byte(strconv.Itoa(i)))
		rows = append(rows, []any{i, hex.EncodeToString(sum[:])})
	}
	tbl = l.appendRows(tbl, rows, nil)
	files := l.spark("SELECT file_path, file_size_in_bytes FROM " +
		"db.metrics.files")
	if len(files) < 4 {
		t.Errorf("a 262144-byte target wrote %d file(s)", len(files))
	}
	// Java rolls on the buffered size; iceberg-go only counts flushed row
	// groups, so the default 128 MB row group hides a smaller target.
	gap(t, "G06b", "write.target-file-size-bytes below the Parquet "+
		"row-group size is ignored: the writer measures flushed bytes only",
		func() error {
			plain := l.create("plain_target", tbl.Schema(),
				catalog.WithProperties(props(
					"write.target-file-size-bytes", "262144")))
			l.appendRows(plain, rows, nil)
			count := one(l.spark("SELECT count(*) FROM db.plain_target.files"))
			return check(count != "1", "40000 rows (2.5 MB) went to %s "+
				"file with a 262144-byte target", count)
		})
	for _, f := range files {
		if !strings.HasPrefix(f[0], custom) {
			t.Errorf("data file outside write.data.path: %s", f[0])
		}
	}
	path := strings.TrimPrefix(files[0][0], "file://")
	reader := ok[*file.Reader](t)(file.OpenParquetFile(path, false))
	chunk := ok[*metadata.ColumnChunkMetaData](t)(
		reader.MetaData().RowGroup(0).ColumnChunk(0))
	if got := chunk.Compression().String(); !strings.EqualFold(got,
		"gzip") {
		t.Errorf("write.parquet.compression-codec=gzip wrote %s", got)
	}
	_ = reader.Close()

	for i := 0; i < 5; i++ {
		tbl = l.appendRows(tbl, [][]any{{100_000 + i, "x"}}, nil)
	}
	manifests := ok[int](t)(strconv.Atoi(one(l.spark(
		"SELECT count(*) FROM db.metrics.manifests"))))
	if manifests > 3 {
		t.Errorf("min-count-to-merge 3 left %d manifests after 6 appends",
			manifests)
	}

	// Object storage layout spreads files under hashed prefixes.
	hashed := l.create("hashed", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true)),
		catalog.WithProperties(props("write.object-storage.enabled",
			"true")))
	l.appendRows(hashed, [][]any{{1}}, nil)
	l.spark("INSERT INTO hashed VALUES (2)")
	paths := l.sparkOrdered("SELECT file_path FROM db.hashed.files " +
		"ORDER BY file_path")
	for _, p := range paths {
		rel := strings.TrimPrefix(p, "file://"+l.warehouse)
		if strings.Count(rel, "/") < 6 {
			t.Errorf("object-storage layout ignored: %s", rel)
		}
	}

	// A sort order: files must either be sorted or not claim the order.
	order1 := ok[table.SortOrder](t)(table.NewSortOrder(1,
		[]table.SortField{{SourceIDs: []int{1},
			Transform: iceberg.IdentityTransform{}, Direction: table.SortASC,
			NullOrder: table.NullsFirst}}))
	sorted := l.create("sorted", schema(
		field(1, "id", iceberg.PrimitiveTypes.Int64, true)),
		catalog.WithSortOrder(order1))
	l.appendRows(sorted, [][]any{{3}, {1}, {2}}, nil)
	claims := one(l.spark("SELECT coalesce(max(sort_order_id), 0) FROM " +
		"db.sorted.files"))
	order := strings.Join(l.sparkOrdered(
		"SELECT id FROM sorted ORDER BY _pos"), ",")
	if claims != "0" && order != "1,2,3" {
		t.Errorf("file claims sort order %s but holds %s", claims, order)
	}
}
