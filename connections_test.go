package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConnectionToDSN(t *testing.T) {
	tests := []struct {
		name string
		conn connection
		want []string // substrings that must appear in the DSN
	}{
		{
			name: "basic connection",
			conn: connection{
				User:   "root",
				Pass:   "secret",
				Host:   "localhost:3306",
				Schema: "mydb",
			},
			want: []string{"root:secret@tcp(localhost:3306)/mydb"},
		},
		{
			name: "with params",
			conn: connection{
				User:   "admin",
				Pass:   "pass",
				Host:   "db.example.com",
				Schema: "production",
				Params: map[string]string{
					"foreign_key_checks": "0",
				},
			},
			want: []string{
				"admin:pass@tcp(db.example.com)/production",
				"foreign_key_checks=0",
			},
		},
		{
			name: "empty password",
			conn: connection{
				User:   "root",
				Host:   "127.0.0.1",
				Schema: "test",
			},
			want: []string{"root@tcp(127.0.0.1)/test"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := connectionToDSN(tt.conn)
			for _, sub := range tt.want {
				if !strings.Contains(got, sub) {
					t.Errorf("connectionToDSN() = %q, want substring %q", got, sub)
				}
			}
		})
	}
}

func TestMaskPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	configDir := t.TempDir()
	absolute := filepath.Join(t.TempDir(), "masks.yaml")

	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "home", path: "~/work/masks.yaml", want: filepath.Join(home, "work", "masks.yaml")},
		{name: "absolute", path: absolute, want: absolute},
		{name: "relative", path: "masks.yaml", want: filepath.Join(configDir, "masks.yaml")},
		{name: "relative nested", path: filepath.Join("repo", "masks.yaml"), want: filepath.Join(configDir, "repo", "masks.yaml")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := maskPath(configDir, tt.path)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("maskPath(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}

func TestMaskPathNoHome(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")

	_, err := maskPath(t.TempDir(), "~/masks.yaml")
	if err == nil {
		t.Fatal("maskPath with an empty home returned no error")
	}
}

func TestGetConnections(t *testing.T) {
	dir := t.TempDir()
	badSecond := filepath.Join(dir, "bad.yaml")
	// The second document is not YAML, so its decode returns its own error.
	if err := os.WriteFile(badSecond, []byte("src:\n  schema: db\n---\n[\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := getConnections(filepath.Join(dir, "missing.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a missing file: error = %v, want %v", err, os.ErrNotExist)
	}
	if _, err := getConnections(badSecond); err == nil || !strings.Contains(err.Error(), "yaml:") {
		t.Errorf("a second document that is not YAML: error = %v, want its YAML error", err)
	}

	// With the wrong indent, `pass` reads as a connection whose value is the password.
	outdented := filepath.Join(dir, "outdented.yaml")
	if err := os.WriteFile(outdented, []byte("src:\n  user: root\npass: hunter2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := getConnections(outdented)
	if err == nil || !strings.Contains(err.Error(), "line 3: not a connection entry") || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("a pass line with the wrong indent: error = %v, want its line and not its value", err)
	}
}
