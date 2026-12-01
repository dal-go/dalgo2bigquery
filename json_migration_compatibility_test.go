package bigquery

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// Frozen pre-migration parser; only tests execute the legacy codec.
func migrationLegacyParseJSON(raw []byte, limit int) (any, error) {
	if limit <= 0 || limit > MaxResponseBytes || len(raw) > limit {
		return nil, fail("response_limit")
	}
	if !utf8.Valid(raw) || !migrationLegacyValidSurrogates(raw) {
		return nil, fail("malformed_wire")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	value, err := migrationLegacyParseValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err = dec.Token(); err != io.EOF {
		return nil, fail("malformed_wire")
	}
	return value, nil
}
func migrationLegacyValidSurrogates(raw []byte) bool {
	// Decoder validates syntax. This pass rejects lone escaped UTF-16 surrogates
	// before encoding/json can replace them with U+FFFD. Escaped backslashes skip.
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) {
			return false
		}
		if raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return false
		}
		n, e := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if e != nil {
			return false
		}
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return false
		}
		if n >= 0xd800 && n <= 0xdbff {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, e := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if e != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}
func migrationLegacyParseValue(d *json.Decoder, depth int) (any, error) {
	if depth > MaxDepth {
		return nil, fail("response_limit")
	}
	t, e := d.Token()
	if e != nil {
		return nil, fail("malformed_wire")
	}
	switch t {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			k, e := d.Token()
			s, ok := k.(string)
			if e != nil || !ok {
				return nil, fail("malformed_wire")
			}
			if _, exists := m[s]; exists {
				return nil, fail("malformed_wire")
			}
			v, e := migrationLegacyParseValue(d, depth+1)
			if e != nil {
				return nil, e
			}
			m[s] = v
		}
		end, e := d.Token()
		if e != nil || end != json.Delim('}') {
			return nil, fail("malformed_wire")
		}
		return m, nil
	case json.Delim('['):
		a := []any{}
		for d.More() {
			v, e := migrationLegacyParseValue(d, depth+1)
			if e != nil {
				return nil, e
			}
			a = append(a, v)
		}
		end, e := d.Token()
		if e != nil || end != json.Delim(']') {
			return nil, fail("malformed_wire")
		}
		return a, nil
	}
	switch t.(type) {
	case string, bool, json.Number:
		return t, nil
	}
	if t == nil {
		return nil, nil
	}
	return nil, fail("malformed_wire")
}

func TestMigrationParseParity(t *testing.T) {
	inputs := []string{`null`, `[]`, `{}`, `{"x":9007199254740993,"n":1.2300e+4}`, `{"x":1,"x":2}`, `{"x":1,"\u0078":2}`, `{"x":{"a":1,"a":2}}`, `{"x":"\ud800"}`, `{"x":"\ud800\udc00"}`, `{"x":"<>&\u2028\u2029"}`, `{"x":1} {}`, `{"x":1}x`, `{"x":}`, `{"x"}`, `{"x":1,}`, ``, ` `, `1e9999`, `-0`, `{"x":"` + string([]byte{255}) + `"}`, strings.Repeat("[", MaxDepth+2) + strings.Repeat("]", MaxDepth+2)}
	for depth := MaxDepth - 1; depth <= MaxDepth+2; depth++ {
		for _, tail := range []string{"", " ", "]", "}", "/", "x", ",", "0", "{}"} {
			inputs = append(inputs, strings.Repeat("[", depth)+tail)
		}
	}
	inputs = append(inputs, `{"x":1]`, `{"x":]`, `[}`, `[0}`, `{"x":[0}}`, `[{"x":0]]`)
	for depth := MaxDepth - 1; depth <= MaxDepth+1; depth++ {
		inputs = append(inputs, strings.Repeat(`{"x":`, depth)+`]`)
	}
	doc := `{"unicode":"é😀","items":[null,true,9007199254740993,1.2300e+4,{"a":[]}]}`
	for i := 0; i <= len(doc); i++ {
		inputs = append(inputs, doc[:i])
	}
	for _, raw := range inputs {
		want, we := migrationLegacyParseJSON([]byte(raw), MaxResponseBytes)
		got, ge := ParseJSON([]byte(raw), MaxResponseBytes)
		if !reflect.DeepEqual(got, want) || errorCodeMigration(ge) != errorCodeMigration(we) {
			t.Fatalf("parse %q: %#v/%v want %#v/%v", raw, got, ge, want, we)
		}
		if we == nil {
			wb, we := canonical(want)
			gb, ge := CanonicalJSON([]byte(raw))
			if errorCodeMigration(ge) != errorCodeMigration(we) || !bytes.Equal(gb, wb) {
				t.Fatalf("canonical %q: %s/%v want %s", raw, gb, ge, wb)
			}
		}
	}
}
func errorCodeMigration(e error) string {
	if e == nil {
		return ""
	}
	return e.Error()
}

func TestMigrationLedgerLegacyBytesAndReads(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ledger")
	l, e := NewFileLedger(dir)
	if e != nil {
		t.Fatal(e)
	}
	state := emptyLedger()
	state.Runs["z<>&"] = runRecord{Receipt: Receipt{RunID: "<>&\u2028\u2029", Warnings: []string{}, CacheHit: new(bool)}, SeenTokens: map[string]bool{"z": false, "a": true}}
	state.Runs["a"] = runRecord{}
	want, e := json.Marshal(state)
	if e != nil {
		t.Fatal(e)
	}
	if e = l.update(func(s *ledgerState) error { *s = state; return nil }); e != nil {
		t.Fatal(e)
	}
	got, e := os.ReadFile(filepath.Join(dir, "session.json"))
	if e != nil || !bytes.Equal(got, want) {
		t.Fatalf("ledger bytes %s/%v want %s", got, e, want)
	}
	fixtures := []string{`{"version":1,"previews":{},"runs":{}}`, `{"VERSION":1,"PREVIEWS":{},"RUNS":{}}`, `{"version":0,"version":1,"previews":{},"runs":{}}`, `{"version":1,"previews":{},"runs":{}} {}tail`, `{"version":1,"previews":{},"runs":{},"unknown":1}`, `{"version":1,"previews":{},"runs":{"r":{"receipt":{"reason":"` + string([]byte{255}) + `"}}}}`, `{"version":1,"previews":{},"runs":null}`, `{"version":1,"previews":{},"runs":{}`, `{"version":1.0,"previews":{},"runs":{}}`}
	for _, raw := range fixtures {
		expected := emptyLedger()
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.DisallowUnknownFields()
		we := dec.Decode(&expected)
		if we != nil || expected.Version != 1 || expected.Runs == nil || expected.Previews == nil {
			we = fail("invalid_input")
		}
		if e = os.WriteFile(filepath.Join(dir, "session.json"), []byte(raw), 0600); e != nil {
			t.Fatal(e)
		}
		actual, ae := l.readState(context.Background())
		if errorCodeMigration(ae) != errorCodeMigration(we) || (we == nil && !reflect.DeepEqual(actual, expected)) {
			t.Fatalf("ledger %q: %#v/%v want %#v/%v", raw, actual, ae, expected, we)
		}
	}
}

func TestMigrationCopyLegacyOracle(t *testing.T) {
	values := []Receipt{{}, {RunID: "<>&\u2028\u2029", Warnings: []string{}, Job: &JobRef{}, CacheHit: new(bool), ProcessedBytes: new(string)}, {Warnings: []string{"é", string([]byte{255})}}}
	for _, v := range values {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		var want Receipt
		if e = json.Unmarshal(b, &want); e != nil {
			t.Fatal(e)
		}
		got, e := jsonCopy(v)
		if e != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("copy %#v/%v want %#v", got, e, want)
		}
	}
}

type migrationCustomJSON struct{}

func (migrationCustomJSON) MarshalJSON() ([]byte, error) { return []byte(`{"z":null,"a":"<>&"}`), nil }
func TestMigrationMarshalShapes(t *testing.T) {
	values := []any{Receipt{}, Preview{}, ReadPlan{}, cursorState{}, []Field(nil), []Field{}, map[string]any{"z": nil, "a": []any{}, "raw": json.RawMessage(` {"n":9007199254740993,"x":null} `), "custom": migrationCustomJSON{}, "number": json.Number("1.2300e+4")}, map[string]any{"bad": make(chan int)}}
	for _, v := range values {
		want, we := json.Marshal(v)
		got, ge := marshalJSON(v)
		if !bytes.Equal(got, want) || errorCodeMigration(ge) != errorCodeMigration(we) || reflect.TypeOf(ge) != reflect.TypeOf(we) {
			t.Fatalf("marshal %T: %q/%v want %q/%v", v, got, ge, want, we)
		}
	}
}
