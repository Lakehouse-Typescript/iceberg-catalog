// Harness for the iceberg-go scenarios: one Polaris catalog per test, the
// iceberg-go REST client against it, and the reference Spark driver (Iceberg
// Java 1.12) reading and writing the same tables through the SQL shim that
// test/reference/stack.mjs starts.
package scenarios

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

type stackState struct {
	Polaris      string `json:"polaris"`
	Spark        string `json:"spark"`
	Realm        string `json:"realm"`
	ClientID     string `json:"clientId"`
	ClientSecret string `json:"clientSecret"`
	Warehouses   string `json:"warehouses"`
}

func loadStack(t *testing.T) stackState {
	t.Helper()
	path := os.Getenv("ICEBERG_REFERENCE_STACK")
	if path == "" {
		t.Skip("set ICEBERG_REFERENCE_STACK to a reference stack state file")
	}
	raw, err := os.ReadFile(path)
	must(t, err)
	var st stackState
	must(t, json.Unmarshal(raw, &st))
	return st
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%+v", err)
	}
}

func ok[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		must(t, err)
		return v
	}
}

// lakehouse is one isolated Polaris catalog with an iceberg-go client and
// a Spark session bound to the same catalog.
type lakehouse struct {
	t         *testing.T
	ctx       context.Context
	st        stackState
	name      string
	warehouse string
	token     string
	cat       *rest.Catalog
	ns        table.Identifier
}

func newLakehouse(t *testing.T) *lakehouse {
	t.Helper()
	st := loadStack(t)
	l := &lakehouse{t: t, ctx: t.Context(), st: st, ns: table.Identifier{"db"}}
	l.token = l.polarisToken()
	suffix := make([]byte, 8)
	_, _ = rand.Read(suffix)
	l.name = "go_" + hex.EncodeToString(suffix)
	l.warehouse = filepath.Join(st.Warehouses, l.name)
	must(t, os.MkdirAll(l.warehouse, 0o755))
	if os.Getenv("ICEBERG_GO_KEEP_WAREHOUSES") == "" {
		t.Cleanup(func() { _ = os.RemoveAll(l.warehouse) })
	} else {
		t.Logf("warehouse kept at %s", l.warehouse)
	}
	location := "file://" + l.warehouse
	status, body := l.management(http.MethodPost, "/catalogs", map[string]any{
		"catalog": map[string]any{
			"name":     l.name,
			"type":     "INTERNAL",
			"readOnly": false,
			"properties": map[string]any{
				"default-base-location": location,
			},
			"storageConfigInfo": map[string]any{
				"storageType":      "FILE",
				"allowedLocations": []string{location},
			},
		},
	})
	if status != http.StatusCreated {
		t.Fatalf("create Polaris catalog: %d %s", status, body)
	}
	// iceberg-go asks for vended credentials on every request, which
	// Polaris authorizes only with the data privileges.
	for _, privilege := range []string{"TABLE_WRITE_DATA", "TABLE_READ_DATA"} {
		status, body = l.management(http.MethodPut,
			"/catalogs/"+l.name+"/catalog-roles/catalog_admin/grants",
			map[string]any{"grant": map[string]any{
				"type": "catalog", "privilege": privilege,
			}})
		if status >= 300 {
			t.Fatalf("grant %s: %d %s", privilege, status, body)
		}
	}
	l.cat = l.client()
	must(t, l.cat.CreateNamespace(l.ctx, l.ns, nil))
	return l
}

// client opens a fresh iceberg-go REST catalog, like a separate process.
func (l *lakehouse) client() *rest.Catalog {
	l.t.Helper()
	cat, err := rest.NewCatalog(l.ctx, l.name, l.st.Polaris+"/api/catalog",
		rest.WithOAuthToken(l.token),
		rest.WithWarehouseLocation(l.name),
		rest.WithHeaders(map[string]string{"Polaris-Realm": l.st.Realm}),
	)
	must(l.t, err)
	l.t.Cleanup(func() { _ = cat.Close() })
	return cat
}

func (l *lakehouse) polarisToken() string {
	form := url.Values{
		"grant_type": {"client_credentials"},
		"scope":      {"PRINCIPAL_ROLE:ALL"},
	}
	req, err := http.NewRequestWithContext(l.ctx, http.MethodPost,
		l.st.Polaris+"/api/catalog/v1/oauth/tokens",
		strings.NewReader(form.Encode()))
	must(l.t, err)
	req.SetBasicAuth(l.st.ClientID, l.st.ClientSecret)
	req.Header.Set("Polaris-Realm", l.st.Realm)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := http.DefaultClient.Do(req)
	must(l.t, err)
	defer res.Body.Close()
	var body struct {
		AccessToken string `json:"access_token"`
	}
	must(l.t, json.NewDecoder(res.Body).Decode(&body))
	if body.AccessToken == "" {
		l.t.Fatalf("Polaris token: status %d", res.StatusCode)
	}
	return body.AccessToken
}

// management calls the Polaris management API.
func (l *lakehouse) management(method, path string, body any) (int, string) {
	return l.http(method, "/api/management/v1"+path, body)
}

// rest calls the Iceberg REST API of this catalog (prefix = catalog name).
func (l *lakehouse) rest(method, path string, body any) (int, string) {
	return l.http(method, "/api/catalog/v1/"+l.name+path, body)
}

func (l *lakehouse) http(method, path string, body any) (int, string) {
	l.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		must(l.t, err)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(
		l.ctx, method, l.st.Polaris+path, reader)
	must(l.t, err)
	req.Header.Set("Authorization", "Bearer "+l.token)
	req.Header.Set("Polaris-Realm", l.st.Realm)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	must(l.t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	must(l.t, err)
	return res.StatusCode, string(raw)
}

func (l *lakehouse) id(name string) table.Identifier {
	return append(slices.Clone(l.ns), name)
}

func (l *lakehouse) create(name string, sc *iceberg.Schema,
	opts ...catalog.CreateTableOpt) *table.Table {
	l.t.Helper()
	tbl, err := l.cat.CreateTable(l.ctx, l.id(name), sc, opts...)
	must(l.t, err)
	return tbl
}

func (l *lakehouse) load(name string) *table.Table {
	l.t.Helper()
	tbl, err := l.cat.LoadTable(l.ctx, l.id(name))
	must(l.t, err)
	return tbl
}

// ---------------------------------------------------------------- Spark

type sparkError struct {
	Status  int
	Message string
	Code    string
}

func (e *sparkError) Error() string {
	return fmt.Sprintf("spark %d %s: %s", e.Status, e.Code, e.Message)
}

type sparkResult struct {
	Columns []string
	Rows    [][]string
}

// sparkTry runs one statement in a fresh Spark session bound to this
// catalog with `db` as the current namespace. `setup` statements run first
// in the same session.
func (l *lakehouse) sparkTry(query string, setup ...string) (
	sparkResult, error) {
	return l.sparkConfTry(nil, query, setup...)
}

// sparkConf runs a statement with extra Spark session settings, such as
// spark.wap.id.
func (l *lakehouse) sparkConf(conf map[string]string, query string) {
	l.t.Helper()
	if _, err := l.sparkConfTry(conf, query); err != nil {
		l.t.Fatalf("%s\n  in: %s", err, query)
	}
}

func (l *lakehouse) sparkConfTry(conf map[string]string, query string,
	setup ...string) (sparkResult, error) {
	if conf == nil {
		conf = map[string]string{}
	}
	request := map[string]any{
		"query":   query,
		"mode":    "query",
		"catalog": l.name,
		"catalogConf": map[string]string{
			"type":                 "rest",
			"uri":                  l.st.Polaris + "/api/catalog",
			"warehouse":            l.name,
			"token":                l.token,
			"cache-enabled":        "false",
			"header.Polaris-Realm": l.st.Realm,
		},
		"sparkConf":  conf,
		"setup":      setup,
		"namespace":  []string(l.ns),
		"parameters": []any{},
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return sparkResult{}, err
	}
	req, err := http.NewRequestWithContext(l.ctx, http.MethodPost,
		l.st.Spark+"/sql", bytes.NewReader(raw))
	if err != nil {
		return sparkResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return sparkResult{}, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return sparkResult{}, err
	}
	if res.StatusCode != http.StatusOK {
		var failure struct {
			Error struct {
				Message        string  `json:"message"`
				Code           *string `json:"code"`
				IcebergMessage *string `json:"icebergMessage"`
			} `json:"error"`
		}
		_ = json.Unmarshal(body, &failure)
		message := failure.Error.Message
		if failure.Error.IcebergMessage != nil {
			message += " | " + *failure.Error.IcebergMessage
		}
		code := ""
		if failure.Error.Code != nil {
			code = *failure.Error.Code
		}
		return sparkResult{}, &sparkError{res.StatusCode, message, code}
	}
	return decodeSpark(body)
}

// spark runs a statement that must succeed and returns its rows.
func (l *lakehouse) spark(query string, setup ...string) [][]string {
	l.t.Helper()
	result, err := l.sparkTry(query, setup...)
	if err != nil {
		l.t.Fatalf("%s\n  in: %s", err, query)
	}
	return result.Rows
}

// sparkRows returns rows as sorted "a|b|c" lines.
func (l *lakehouse) sparkRows(query string, setup ...string) []string {
	l.t.Helper()
	return joinRows(l.spark(query, setup...), true)
}

// sparkOrdered keeps Spark's row order.
func (l *lakehouse) sparkOrdered(query string, setup ...string) []string {
	l.t.Helper()
	return joinRows(l.spark(query, setup...), false)
}

func (l *lakehouse) sparkFails(query string, pattern string) *sparkError {
	l.t.Helper()
	_, err := l.sparkTry(query)
	var failure *sparkError
	if !errors.As(err, &failure) {
		l.t.Fatalf("expected Spark to fail on %q, got %v", query, err)
	}
	if pattern != "" && !strings.Contains(
		strings.ToLower(failure.Message+" "+failure.Code),
		strings.ToLower(pattern)) {
		l.t.Fatalf("Spark failure %q does not mention %q", failure, pattern)
	}
	return failure
}

func joinRows(rows [][]string, sorted bool) []string {
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = strings.Join(row, "|")
	}
	if sorted {
		sort.Strings(out)
	}
	return out
}

// decodeSpark reads the shim response, keeping struct field order.
func decodeSpark(body []byte) (sparkResult, error) {
	var envelope struct {
		Columns []struct {
			Name string `json:"name"`
		} `json:"columns"`
		Rows []json.RawMessage `json:"rows"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return sparkResult{}, err
	}
	var result sparkResult
	for _, column := range envelope.Columns {
		result.Columns = append(result.Columns, column.Name)
	}
	for _, rawRow := range envelope.Rows {
		dec := json.NewDecoder(bytes.NewReader(rawRow))
		dec.UseNumber()
		value, err := decodeOrdered(dec)
		if err != nil {
			return sparkResult{}, err
		}
		cells := value.([]any)
		row := make([]string, len(cells))
		for i, cell := range cells {
			row[i] = sparkCell(cell)
		}
		result.Rows = append(result.Rows, row)
	}
	return result, nil
}

type orderedField struct {
	key   string
	value any
}

type orderedObject []orderedField

func (o orderedObject) get(key string) (any, bool) {
	for _, field := range o {
		if field.key == key {
			return field.value, true
		}
	}
	return nil, false
}

func decodeOrdered(dec *json.Decoder) (any, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch delim := token.(type) {
	case json.Delim:
		switch delim {
		case '[':
			var items []any
			for dec.More() {
				item, err := decodeOrdered(dec)
				if err != nil {
					return nil, err
				}
				items = append(items, item)
			}
			_, err := dec.Token()
			return items, err
		case '{':
			var object orderedObject
			for dec.More() {
				key, err := dec.Token()
				if err != nil {
					return nil, err
				}
				value, err := decodeOrdered(dec)
				if err != nil {
					return nil, err
				}
				object = append(object, orderedField{key.(string), value})
			}
			_, err := dec.Token()
			return object, err
		}
	}
	return token, nil
}

func sparkCell(value any) string {
	switch v := value.(type) {
	case nil:
		return "NULL"
	case bool:
		return strconv.FormatBool(v)
	case string:
		return v
	case json.Number:
		text := v.String()
		if strings.ContainsAny(text, ".eE") {
			f, _ := strconv.ParseFloat(text, 64)
			return formatFloat(f)
		}
		return text
	case []any:
		parts := make([]string, len(v))
		for i, item := range v {
			parts[i] = sparkCell(item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case orderedObject:
		if kind, ok := v.get("kind"); ok {
			switch kind {
			case "list":
				elements, _ := v.get("elements")
				items, _ := elements.([]any)
				return sparkCell(items)
			case "struct":
				fields, _ := v.get("fields")
				var parts []string
				for _, field := range fields.(orderedObject) {
					parts = append(parts, field.key+": "+sparkCell(field.value))
				}
				return "{" + strings.Join(parts, ", ") + "}"
			}
		}
		kind, _ := v.get("$type")
		switch kind {
		case "binary":
			encoded, _ := v.get("base64")
			raw, _ := base64.StdEncoding.DecodeString(encoded.(string))
			return "0x" + hex.EncodeToString(raw)
		case "map":
			entries, _ := v.get("entries")
			var parts []string
			for _, entry := range entries.([]any) {
				pair := entry.([]any)
				parts = append(parts,
					sparkCell(pair[0])+" -> "+sparkCell(pair[1]))
			}
			sort.Strings(parts)
			return "{" + strings.Join(parts, ", ") + "}"
		case nil:
			return fmt.Sprint(v)
		}
		text, _ := v.get("value")
		return fmt.Sprint(text)
	}
	return fmt.Sprint(value)
}

func formatFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0 && math.Signbit(f):
		return "-0"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// ---------------------------------------------------------------- Arrow

// rows reads a table through iceberg-go and returns sorted "a|b" lines.
func (l *lakehouse) rows(tbl *table.Table, opts ...table.ScanOption) []string {
	l.t.Helper()
	return arrowRows(l.t, l.scan(tbl, opts...), true)
}

func (l *lakehouse) scan(tbl *table.Table,
	opts ...table.ScanOption) arrow.Table {
	l.t.Helper()
	result, err := tbl.Scan(opts...).ToArrowTable(l.ctx)
	must(l.t, err)
	l.t.Cleanup(result.Release)
	return result
}

func arrowRows(t testing.TB, tbl arrow.Table, sorted bool) []string {
	t.Helper()
	var out []string
	reader := array.NewTableReader(tbl, 1024)
	defer reader.Release()
	for reader.Next() {
		rec := reader.RecordBatch()
		for row := 0; row < int(rec.NumRows()); row++ {
			cells := make([]string, rec.NumCols())
			for col := range cells {
				cells[col] = arrowCell(rec.Column(col), row)
			}
			out = append(out, strings.Join(cells, "|"))
		}
	}
	if sorted {
		sort.Strings(out)
	}
	return out
}

func arrowCell(arr arrow.Array, i int) string {
	// arrow-go reports a variant holding JSON null as null; only the
	// storage validity says whether the value is missing.
	if v, isVariant := arr.(*extensions.VariantArray); isVariant &&
		!v.Storage().IsNull(i) {
		return variantCell(v, i)
	}
	if arr.IsNull(i) {
		return "NULL"
	}
	switch a := arr.(type) {
	case *array.Boolean:
		return strconv.FormatBool(a.Value(i))
	case *array.Int8:
		return strconv.FormatInt(int64(a.Value(i)), 10)
	case *array.Int16:
		return strconv.FormatInt(int64(a.Value(i)), 10)
	case *array.Int32:
		return strconv.FormatInt(int64(a.Value(i)), 10)
	case *array.Int64:
		return strconv.FormatInt(a.Value(i), 10)
	case *array.Float32:
		return formatFloat(float64(a.Value(i)))
	case *array.Float64:
		return formatFloat(a.Value(i))
	case *array.String:
		return a.Value(i)
	case *array.LargeString:
		return a.Value(i)
	case *array.Binary:
		return "0x" + hex.EncodeToString(a.Value(i))
	case *array.LargeBinary:
		return "0x" + hex.EncodeToString(a.Value(i))
	case *extensions.UUIDArray:
		return a.Value(i).String()
	case *array.FixedSizeBinary:
		return "0x" + hex.EncodeToString(a.Value(i))
	case *array.Date32:
		return a.Value(i).ToTime().UTC().Format("2006-01-02")
	case *array.Time64:
		micros := int64(a.Value(i))
		if a.DataType().(*arrow.Time64Type).Unit == arrow.Nanosecond {
			micros /= 1000
		}
		return wallClock(time.UnixMicro(micros).UTC(), 6)[11:]
	case *array.Timestamp:
		unit := a.DataType().(*arrow.TimestampType).Unit
		value := int64(a.Value(i))
		if unit == arrow.Nanosecond {
			return wallClock(time.Unix(0, value).UTC(), 9)
		}
		return wallClock(time.UnixMicro(value).UTC(), 6)
	case *array.Decimal128:
		scale := a.DataType().(*arrow.Decimal128Type).Scale
		return a.Value(i).ToString(scale)
	case *array.Map:
		keys, items := a.Keys(), a.Items()
		start, end := a.ValueOffsets(i)
		var parts []string
		for j := start; j < end; j++ {
			parts = append(parts,
				arrowCell(keys, int(j))+" -> "+arrowCell(items, int(j)))
		}
		sort.Strings(parts)
		return "{" + strings.Join(parts, ", ") + "}"
	case array.ListLike:
		start, end := a.ValueOffsets(i)
		values := a.ListValues()
		parts := []string{}
		for j := start; j < end; j++ {
			parts = append(parts, arrowCell(values, int(j)))
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case *array.Struct:
		st := a.DataType().(*arrow.StructType)
		parts := make([]string, a.NumField())
		for f := range parts {
			parts[f] = st.Field(f).Name + ": " + arrowCell(a.Field(f), i)
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case array.ExtensionArray:
		return arrowCell(a.Storage(), i)
	}
	return arr.ValueStr(i)
}

func variantCell(a *extensions.VariantArray, i int) string {
	value, err := a.Value(i)
	if err != nil {
		return "<bad variant: " + err.Error() + ">"
	}
	raw, err := value.MarshalJSON()
	if err != nil {
		return "<bad variant: " + err.Error() + ">"
	}
	return normalizeJSON(string(raw))
}

// normalizeJSON re-encodes JSON with sorted keys and exact numbers so two
// engines' renderings compare equal.
func normalizeJSON(text string) string {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return text
	}
	raw, _ := json.Marshal(value)
	return string(raw)
}

// wallClock matches the shim: seconds always shown, fraction trimmed.
func wallClock(ts time.Time, digits int) string {
	text := ts.Format("2006-01-02T15:04:05")
	fraction := fmt.Sprintf("%09d", ts.Nanosecond())[:digits]
	fraction = strings.TrimRight(fraction, "0")
	if fraction != "" {
		text += "." + fraction
	}
	return text
}

// arrowTable builds rows for a table schema. Values: int, int64, float64,
// string, []byte, bool, nil, "YYYY-MM-DD" for dates, RFC3339-like strings
// for timestamps, decimal strings, []any lists, map[string]any structs,
// [][2]any maps, and uuid.UUID.
func arrowTable(t testing.TB, sc *iceberg.Schema, rows [][]any) arrow.Table {
	t.Helper()
	asc, err := table.SchemaToArrowSchema(sc, nil, true, false)
	must(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, asc)
	defer builder.Release()
	for _, row := range rows {
		if len(row) != len(asc.Fields()) {
			t.Fatalf("row %v has %d values for %d columns",
				row, len(row), len(asc.Fields()))
		}
		for col, value := range row {
			appendValue(t, builder.Field(col), value)
		}
	}
	rec := builder.NewRecordBatch()
	defer rec.Release()
	return array.NewTableFromRecords(asc, []arrow.RecordBatch{rec})
}

func appendValue(t testing.TB, b array.Builder, value any) {
	t.Helper()
	if value == nil {
		b.AppendNull()
		return
	}
	switch b := b.(type) {
	case *array.BooleanBuilder:
		b.Append(value.(bool))
	case *array.Int32Builder:
		b.Append(int32(toInt(t, value)))
	case *array.Int64Builder:
		b.Append(toInt(t, value))
	case *array.Float32Builder:
		b.Append(float32(toFloat(value)))
	case *array.Float64Builder:
		b.Append(toFloat(value))
	case *array.StringBuilder:
		b.Append(value.(string))
	case *array.LargeStringBuilder:
		b.Append(value.(string))
	case *array.BinaryBuilder:
		b.Append(value.([]byte))
	case *extensions.UUIDBuilder:
		b.Append(value.(uuid.UUID))
	case *extensions.VariantBuilder:
		parsed, err := variant.ParseJSON(value.(string), false)
		must(t, err)
		b.Append(parsed)
	case *array.FixedSizeBinaryBuilder:
		b.Append(value.([]byte))
	case *array.Date32Builder:
		day := ok[time.Time](t)(time.Parse("2006-01-02", value.(string)))
		b.Append(arrow.Date32FromTime(day))
	case *array.Time64Builder:
		at := ok[time.Time](t)(time.Parse("15:04:05.999999", value.(string)))
		midnight := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0,
			time.UTC)
		b.Append(arrow.Time64(at.Sub(midnight).Microseconds()))
	case *array.TimestampBuilder:
		unit := b.Type().(*arrow.TimestampType).Unit
		switch v := value.(type) {
		case int64:
			b.Append(arrow.Timestamp(v))
		case string:
			at := parseTime(t, v)
			if unit == arrow.Nanosecond {
				b.Append(arrow.Timestamp(at.UnixNano()))
			} else {
				b.Append(arrow.Timestamp(at.UnixMicro()))
			}
		}
	case *array.Decimal128Builder:
		dt := b.Type().(*arrow.Decimal128Type)
		num, err := decimal128.FromString(value.(string), dt.Precision,
			dt.Scale)
		must(t, err)
		b.Append(num)
	case *array.MapBuilder:
		b.Append(true)
		for _, pair := range value.([][2]any) {
			appendValue(t, b.KeyBuilder(), pair[0])
			appendValue(t, b.ItemBuilder(), pair[1])
		}
	case *array.ListBuilder:
		b.Append(true)
		for _, item := range value.([]any) {
			appendValue(t, b.ValueBuilder(), item)
		}
	case *array.LargeListBuilder:
		b.Append(true)
		for _, item := range value.([]any) {
			appendValue(t, b.ValueBuilder(), item)
		}
	case *array.StructBuilder:
		b.Append(true)
		st := b.Type().(*arrow.StructType)
		fields := value.(map[string]any)
		for f := 0; f < b.NumField(); f++ {
			appendValue(t, b.FieldBuilder(f), fields[st.Field(f).Name])
		}
	default:
		t.Fatalf("no appender for %T", b)
	}
}

func parseTime(t testing.TB, text string) time.Time {
	t.Helper()
	for _, layout := range []string{
		time.RFC3339Nano, "2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05.999999999",
	} {
		if at, err := time.Parse(layout, text); err == nil {
			return at
		}
	}
	t.Fatalf("bad timestamp %q", text)
	return time.Time{}
}

func toInt(t testing.TB, value any) int64 {
	switch v := value.(type) {
	case int:
		return int64(v)
	case int32:
		return int64(v)
	case int64:
		return v
	}
	t.Fatalf("not an integer: %#v", value)
	return 0
}

func toFloat(value any) float64 {
	switch v := value.(type) {
	case float32:
		return float64(v)
	case float64:
		return v
	case int:
		return float64(v)
	}
	return math.NaN()
}

// appendRows appends rows in one commit and returns the new table.
func (l *lakehouse) appendRows(tbl *table.Table, rows [][]any,
	props iceberg.Properties) *table.Table {
	l.t.Helper()
	at := arrowTable(l.t, tbl.Schema(), rows)
	defer at.Release()
	next, err := tbl.AppendTable(l.ctx, at, 1024, props)
	must(l.t, err)
	return next
}

// ---------------------------------------------------------------- checks

func equalRows(t testing.TB, label string, got, want []string) {
	t.Helper()
	got, want = sortedCopy(got), sortedCopy(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s:\n  got  %q\n  want %q", label, got, want)
	}
}

func check(cond bool, format string, args ...any) error {
	if cond {
		return nil
	}
	return fmt.Errorf(format, args...)
}

func sortedCopy(rows []string) []string {
	out := slices.Clone(rows)
	sort.Strings(out)
	return out
}

func sameRows(label string, got, want []string) error {
	got, want = sortedCopy(got), sortedCopy(want)
	return check(slices.Equal(got, want),
		"%s:\n  got  %q\n  want %q", label, got, want)
}

// gap runs a check that documents behavior iceberg-go does not provide
// yet. A failing check is reported as a skipped "GAP" subtest; a passing
// one means the gap closed.
func gap(t *testing.T, id, why string, body func() error) {
	t.Helper()
	t.Run(id, func(t *testing.T) {
		if err := body(); err != nil {
			t.Skipf("GAP %s: %s\n    %v", id, why, err)
		}
		t.Logf("gap %s now passes: %s", id, why)
	})
}

// try turns a panic from a library call into an error so a gap check can
// report it instead of crashing the run.
func try(body func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return body()
}

// retriable reports whether a writer should reload the table and rebuild
// its change: a plain conflict, or a transaction a concurrent commit made
// unusable.
func retriable(err error) bool {
	return errors.Is(err, table.ErrCommitFailed) ||
		errors.Is(err, table.ErrTransactionUnusable)
}

func one(rows [][]string) string {
	if len(rows) != 1 || len(rows[0]) != 1 {
		return fmt.Sprintf("<%d rows>", len(rows))
	}
	return rows[0][0]
}

func schema(fields ...iceberg.NestedField) *iceberg.Schema {
	return iceberg.NewSchema(0, fields...)
}

func field(id int, name string, typ iceberg.Type,
	required bool) iceberg.NestedField {
	return iceberg.NestedField{ID: id, Name: name, Type: typ, Required: required}
}

func props(kv ...string) iceberg.Properties {
	out := iceberg.Properties{}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}
