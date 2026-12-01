package bigquery

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"io"
)

// Keep persisted and wire encodings compatible with the original codec.
func marshalJSON(v any) ([]byte, error)     { return jsonv2.Marshal(v, json.DefaultOptionsV1()) }
func unmarshalJSON(raw []byte, v any) error { return jsonv2.Unmarshal(raw, v, json.DefaultOptionsV1()) }

// Ledger input intentionally accepts one value; callers add whole-input guards
// where their protocol requires them (for example authenticated cursors).
func decodeFirstJSON(r io.Reader, v any) error {
	return jsonv2.UnmarshalDecode(jsontext.NewDecoder(r, json.DefaultOptionsV1()), v, json.DefaultOptionsV1(), jsonv2.RejectUnknownMembers(true))
}
