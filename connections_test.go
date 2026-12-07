package main

import (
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
