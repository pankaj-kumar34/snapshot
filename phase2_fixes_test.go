package snapshot

import "testing"

func TestPhase2WindowsReservedStreamNames(t *testing.T) {
	cases := []string{"CON", "con", "PRN", "AUX", "NUL", "nul.txt", "COM1", "com9.log", "LPT1", "lpt9"}
	for _, name := range cases {
		enc := encodeStreamName(name)
		if enc == name {
			t.Errorf("encodeStreamName(%q) was not escaped", name)
		}
		got, ok := decodeStreamName(enc)
		if !ok || got != name {
			t.Errorf("decodeStreamName(%q) = (%q, %v), want (%q, true)", enc, got, ok, name)
		}
		if _, ok := decodeStreamName(name); ok {
			t.Errorf("decodeStreamName(%q) accepted non-canonical unescaped reserved name", name)
		}
	}
	// Ordinary names remain unchanged.
	for _, name := range []string{"main", "agent-1", "console", "com10", "my.nul"} {
		if enc := encodeStreamName(name); enc != name {
			t.Errorf("encodeStreamName(%q) = %q, want unchanged", name, enc)
		}
	}
}
