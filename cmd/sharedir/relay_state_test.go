package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Пустой токен в relay.json отклоняется: иначе relay стал бы общедоступным.
func TestLoadRelayStateRejectsEmptyToken(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(relayHome(home), 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(token string) {
		data, err := json.Marshal(relayState{Token: token, Addr: "127.0.0.1:22200"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(relayHome(home), "relay.json"), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("")
	if _, _, err := loadRelayState(home); err == nil || !strings.Contains(err.Error(), "relay token is empty") {
		t.Fatalf("пустой токен: %v", err)
	}
	write("secret-token")
	st, id, err := loadRelayState(home)
	if err != nil || st == nil || id == nil {
		t.Fatalf("валидный токен: %v %v %v", err, st, id)
	}
	if st.Token != "secret-token" {
		t.Fatalf("токен = %q", st.Token)
	}
}
