package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"

	mysql "github.com/StirlingMarketingGroup/cool-mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// TestIntegrationGetTables needs a real server. Set SWOOF_TEST_MYSQL_DSN to a
// DSN with no schema, for a user that can create databases.
func TestIntegrationGetTables(t *testing.T) {
	dsn := os.Getenv("SWOOF_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("SWOOF_TEST_MYSQL_DSN is not set")
	}

	const schema = "swoof_tables_test"

	admin, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("drop database if exists`" + schema + "`"); err != nil {
			t.Error(err)
		}
		admin.Close()
	})
	for _, q := range []string{
		"drop database if exists`" + schema + "`",
		"create database`" + schema + "`",
		"create table`" + schema + "`.`users`(`id`int unsigned not null primary key)",
		"create table`" + schema + "`.`user_roles`(`id`int unsigned not null primary key)",
		"create table`" + schema + "`.`orders`(`id`int unsigned not null primary key)",
	} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	cfg, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = schema
	src, err := mysql.NewFromDSN(cfg.FormatDSN(), cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := src.Close(); err != nil {
			t.Error(err)
		}
	})

	noAliases := filepath.Join(t.TempDir(), "aliases.yaml")
	for _, tc := range []struct {
		name   string
		all    bool
		tables []string
		want   []string
	}{
		{name: "a wildcard", tables: []string{"user*"}, want: []string{"user_roles", "users"}},
		{name: "all but the named tables", all: true, tables: []string{"users"}, want: []string{"orders", "user_roles"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"source", "destination"}, tc.tables...)
			got, err := getTables(noAliases, tc.all, &args, src)
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(*got)
			if !slices.Equal(*got, tc.want) {
				t.Errorf("getTables = %v, want %v", *got, tc.want)
			}
		})
	}
}
