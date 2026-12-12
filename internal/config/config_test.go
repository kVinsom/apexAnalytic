package config

import "testing"

func TestInvalidAgents(t *testing.T) {
	for _, v := range []string{"", `[]`, `[{"token":"short","site":"demo"}]`, `[{"token":"long-enough-credential-for-test","site":"demo"},{"token":"long-enough-credential-for-test","site":"demo"}]`} {
		t.Setenv("AGENTS_JSON", v)
		if _, err := Load("receiver"); err == nil {
			t.Fatal("invalid config accepted")
		}
	}
}
