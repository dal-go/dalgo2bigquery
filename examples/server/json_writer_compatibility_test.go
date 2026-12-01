package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	bigquery "github.com/dal-go/dalgo2bigquery"
	"math"
	"reflect"
	"strings"
	"testing"
)

var errMigrationWriter = errors.New("fixture writer failed")
var errMigrationMarshal = errors.New("fixture marshal failed")

type migrationFailMarshal struct{}

func (migrationFailMarshal) MarshalJSON() ([]byte, error) { return nil, errMigrationMarshal }

type migrationWriter struct {
	mode  string
	calls int
	body  bytes.Buffer
}

func (w *migrationWriter) Write(p []byte) (int, error) {
	w.calls++
	switch w.mode {
	case "error":
		return 0, errMigrationWriter
	case "short":
		n := len(p) / 2
		_, _ = w.body.Write(p[:n])
		return n, nil
	case "short-error":
		n := len(p) / 2
		_, _ = w.body.Write(p[:n])
		return n, errMigrationWriter
	default:
		return w.body.Write(p)
	}
}
func TestMigrationBufferedWriterParity(t *testing.T) {
	discovery := bigquery.PublicDiscovery{SourceID: "fixture", Schema: []bigquery.PublicSchemaField{}}
	for i := 0; i < 1500; i++ {
		discovery.Schema = append(discovery.Schema, bigquery.PublicSchemaField{Name: fmt.Sprintf("field_%04d", i), Type: "STRING", Mode: "NULLABLE"})
	}
	page := bigquery.Page{Rows: [][]bigquery.Cell{{{Type: "STRING", Value: strings.Repeat("x", 70000) + "<>&\u2028\u2029"}}}}
	values := []any{discovery, page, map[string]any{"nil": nil, "empty": []string{}}, struct {
		A string
		Z float64
	}{strings.Repeat("x", 70000), math.Inf(1)}, struct {
		A string
		Z migrationFailMarshal
	}{strings.Repeat("x", 70000), migrationFailMarshal{}}}
	for i, value := range values {
		for _, mode := range []string{"ok", "short", "short-error", "error"} {
			t.Run(fmt.Sprintf("value%d/%s", i, mode), func(t *testing.T) {
				old := &migrationWriter{mode: mode}
				wantErr := json.NewEncoder(old).Encode(value)
				got := &migrationWriter{mode: mode}
				gotErr := writeJSON(got, value)
				if got.calls != old.calls || !bytes.Equal(got.body.Bytes(), old.body.Bytes()) || reflect.TypeOf(gotErr) != reflect.TypeOf(wantErr) || migrationErrorText(gotErr) != migrationErrorText(wantErr) || errors.Is(gotErr, errMigrationWriter) != errors.Is(wantErr, errMigrationWriter) || errors.Is(gotErr, errMigrationMarshal) != errors.Is(wantErr, errMigrationMarshal) {
					t.Fatalf("writer parity calls %d/%d bytes %d/%d error %T:%v/%T:%v", got.calls, old.calls, got.body.Len(), old.body.Len(), gotErr, gotErr, wantErr, wantErr)
				}
				if i < 2 && mode == "ok" && (old.calls != 1 || old.body.Len() < 65536 || !bytes.HasSuffix(got.body.Bytes(), []byte("\n"))) {
					t.Fatal("large actual-model fixture did not exercise one complete write")
				}
				if i >= 3 && (got.calls != 0 || got.body.Len() != 0 || gotErr == nil) {
					t.Fatal("serialization failure reached writer")
				}
			})
		}
	}
}
func migrationErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
