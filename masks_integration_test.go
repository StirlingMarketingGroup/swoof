package main

import (
	"compress/gzip"
	"database/sql"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"gopkg.in/yaml.v2"
)

// TestIntegrationMasks needs a real server. Set SWOOF_TEST_MYSQL_DSN to a
// DSN with no schema, for a user that can create databases. It runs the real
// command, because the copy lives in main.
func TestIntegrationMasks(t *testing.T) {
	dsn := os.Getenv("SWOOF_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("SWOOF_TEST_MYSQL_DSN is not set")
	}

	const (
		srcSchema  = "swoof_mask_test_src"
		dstSchema  = "swoof_mask_test_dst"
		dst2Schema = "swoof_mask_test_dst2"
	)

	admin, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, schema := range []string{srcSchema, dstSchema, dst2Schema} {
			if _, err := admin.Exec("drop database if exists`" + schema + "`"); err != nil {
				t.Error(err)
			}
		}
		admin.Close()
	})

	run := func(t *testing.T, queries ...string) {
		t.Helper()
		for _, q := range queries {
			if _, err := admin.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	// reset leaves each schema empty. Every subtest starts with it, so each
	// one passes when it runs alone.
	reset := func(t *testing.T, schemas ...string) {
		t.Helper()
		for _, schema := range schemas {
			run(t, "drop database if exists`"+schema+"`", "create database`"+schema+"`")
		}
	}

	reset(t, srcSchema)
	run(t,
		"create table`"+srcSchema+"`.`users`("+
			"`id`int unsigned not null primary key,"+
			"`Email`varchar(64)not null,"+
			"`Password`varchar(64)null,"+
			"`Balance`decimal(10,2)not null,"+
			"`Display`varchar(70)generated always as (concat(`Email`,'!')) virtual)",
		"insert into`"+srcSchema+"`.`users`(`id`,`Email`,`Password`,`Balance`)values"+
			"(1,'a@example.com','hash1',10.50),"+
			"(2,'b@example.com',null,20.25),"+
			"(3,'c@example.com','hash3',30.00)",
		"create table`"+srcSchema+"`.`orders`("+
			"`OrderID`int unsigned not null primary key,"+
			"`Key`binary(32)not null,"+
			"`Note`varchar(32)not null)",
		"insert into`"+srcSchema+"`.`orders`(`OrderID`,`Key`,`Note`)values"+
			"(1,unhex(sha2('real1',256)),'n1'),"+
			"(2,unhex(sha2('real2',256)),'n2'),"+
			"(3,unhex(sha2('real3',256)),'n3')",
		"create table`"+srcSchema+"`.`CompanyDetails`("+
			"`id`int unsigned not null primary key,"+
			"`Name`varchar(32)not null,"+
			"`Value`varchar(64)not null)",
		"insert into`"+srcSchema+"`.`CompanyDetails`(`id`,`Name`,`Value`)values"+
			"(1,'ApiSecret','s3cr3t'),"+
			"(2,'SiteKey','public')",
		"create table`"+srcSchema+"`.`untouched`("+
			"`id`int unsigned not null primary key,"+
			"`Secret`varchar(32)not null)",
		"insert into`"+srcSchema+"`.`untouched`(`id`,`Secret`)values(1,'alpha'),(2,'beta')",
		"create table`"+srcSchema+"`.`elsewhere`("+
			"`id`int unsigned not null primary key,"+
			"`Secret`varchar(32)not null)",
		"insert into`"+srcSchema+"`.`elsewhere`(`id`,`Secret`)values(1,'hidden')",
		"create table`"+srcSchema+"`.`secrets`("+
			"`id`int unsigned not null primary key,"+
			"`Secret`varchar(32)not null)",
		"create trigger`"+srcSchema+"`.`secrets_bi`before insert on`"+srcSchema+"`.`secrets`for each row set new.`Secret`=new.`Secret`",
		"insert into`"+srcSchema+"`.`secrets`(`id`,`Secret`)values(1,'alpha'),(2,'beta')",
	)

	// Built with no version stamp, so the command skips its update check.
	bin := filepath.Join(t.TempDir(), "swoof")
	// The command runs as its own program, so this process's coverage never
	// includes it. With -test.gocoverdir, the command is built with -cover and
	// writes its coverage into that same folder, and one profile holds both.
	coverDir := flag.Lookup("test.gocoverdir").Value.String()
	buildArgs := []string{"build", "-buildvcs=false", "-o", bin}
	if coverDir != "" {
		// One folder holds one counter mode, so the command takes this process's.
		buildArgs = append(buildArgs, "-cover", "-covermode="+testing.CoverMode())
	}
	if out, err := exec.Command("go", append(buildArgs, ".")...).CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	// The command gets connection names, because it prints a DSN it is given.
	cfg, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	// conn returns a connection for schema. A mask path, when set, is the
	// entry's mask file.
	conn := func(schema, mask string) connection {
		return connection{User: cfg.User, Pass: cfg.Passwd, Host: cfg.Addr, Schema: schema, Mask: mask}
	}
	// writeConnections writes a connections file in dir.
	writeConnections := func(t *testing.T, dir string, conns map[string]connection) string {
		t.Helper()
		body, err := yaml.Marshal(conns)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "connections.yaml")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	connectionsFile := writeConnections(t, t.TempDir(), map[string]connection{
		"src":  conn(srcSchema, ""),
		"dst":  conn(dstSchema, ""),
		"dst2": conn(dst2Schema, ""),
		// With no sql_mode, MySQL stores the leading number of a text value in a
		// decimal column instead of refusing the row.
		"dst_loose": {User: cfg.User, Pass: cfg.Passwd, Host: cfg.Addr, Schema: dstSchema, Params: map[string]string{"sql_mode": "''"}},
	})

	// The command's home is an empty directory, so it reads no real aliases
	// file and writes no table cache into the real one.
	home := t.TempDir()
	command := func(args ...string) *exec.Cmd {
		cmd := exec.Command(bin, append([]string{"-c", connectionsFile}, args...)...)
		cmd.Env = append(os.Environ(), "HOME="+home, "XDG_CONFIG_HOME="+home, "XDG_CACHE_HOME="+home, "GOCOVERDIR="+coverDir)
		return cmd
	}
	// swoof runs the command, which must succeed, and returns its output.
	swoof := func(t *testing.T, args ...string) string {
		t.Helper()
		out, err := command(args...).CombinedOutput()
		if err != nil {
			t.Fatalf("swoof %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	// swoofFail runs the command, which must fail, and returns its output.
	swoofFail := func(t *testing.T, args ...string) string {
		t.Helper()
		out, err := command(args...).CombinedOutput()
		if err == nil {
			t.Fatalf("swoof %v: expected a non-zero exit\n%s", args, out)
		}
		return string(out)
	}
	writeMask := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "masks.yaml")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	goodMask := "users:\n" +
		"  Password: \"if(`Password` is null, null, '')\"\n" +
		"  Balance: \"0\"\n" +
		"orders:\n" +
		"  Key: \"unhex(sha2(concat('orders.Key', hex(`OrderID`)), 256))\"\n" +
		"CompanyDetails:\n" +
		"  Value: \"if(`Name` regexp '(?i)secret$', '', `Value`)\"\n" +
		"elsewhere:\n" +
		"  Secret: \"''\"\n"
	good := writeMask(t, goodMask)

	// selectText returns a query's rows as text. A NULL reads as "NULL".
	selectText := func(t *testing.T, query string) [][]string {
		t.Helper()
		rows, err := admin.Query(query)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		defer rows.Close()
		columns, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		var got [][]string
		for rows.Next() {
			cells := make([]sql.NullString, len(columns))
			dests := make([]any, len(columns))
			for i := range cells {
				dests[i] = &cells[i]
			}
			if err := rows.Scan(dests...); err != nil {
				t.Fatal(err)
			}
			row := make([]string, len(columns))
			for i, cell := range cells {
				row[i] = "NULL"
				if cell.Valid {
					row[i] = cell.String
				}
			}
			got = append(got, row)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return got
	}
	users := func(t *testing.T, schema string) [][]string {
		t.Helper()
		return selectText(t, "select`id`,`Email`,`Password`,`Balance`,`Display`from`"+schema+"`.`users`order by`id`")
	}
	secrets := func(t *testing.T, schema string) [][]string {
		t.Helper()
		return selectText(t, "select`id`,`Secret`from`"+schema+"`.`secrets`order by`id`")
	}
	triggerCount := func(t *testing.T, schema, table string) int {
		t.Helper()
		var n int
		q := "select count(*)from`information_schema`.`TRIGGERS`where`TRIGGER_SCHEMA`='" + schema + "'and`EVENT_OBJECT_TABLE`='" + table + "'"
		if err := admin.QueryRow(q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	tableCount := func(t *testing.T, schema string) int {
		t.Helper()
		var n int
		if err := admin.QueryRow("select count(*)from`information_schema`.`TABLES`where`table_schema`='" + schema + "'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	sourceUsers := users(t, srcSchema)
	maskedUsers := [][]string{
		{"1", "a@example.com", "", "0.00", "a@example.com!"},
		{"2", "b@example.com", "NULL", "0.00", "b@example.com!"},
		{"3", "c@example.com", "", "0.00", "c@example.com!"},
	}
	// checkMaskedCopy compares every column of the four tables with what the
	// good mask file should leave in it.
	checkMaskedCopy := func(t *testing.T, schema string) {
		t.Helper()
		for _, check := range []struct {
			table string
			got   [][]string
			want  [][]string
		}{
			{"users", users(t, schema), maskedUsers},
			{
				"orders",
				selectText(t, "select`OrderID`,lower(hex(`Key`)),`Note`from`"+schema+"`.`orders`order by`OrderID`"),
				selectText(t, "select`OrderID`,sha2(concat('orders.Key',hex(`OrderID`)),256),`Note`from`"+srcSchema+"`.`orders`order by`OrderID`"),
			},
			{
				"CompanyDetails",
				selectText(t, "select*from`"+schema+"`.`CompanyDetails`order by`id`"),
				[][]string{{"1", "ApiSecret", ""}, {"2", "SiteKey", "public"}},
			},
			{
				"untouched",
				selectText(t, "select*from`"+schema+"`.`untouched`order by`id`"),
				selectText(t, "select*from`"+srcSchema+"`.`untouched`order by`id`"),
			},
		} {
			if !reflect.DeepEqual(check.got, check.want) {
				t.Errorf("%s.%s = %v\nwant %v", schema, check.table, check.got, check.want)
			}
		}
	}

	t.Run("masked copy", func(t *testing.T) {
		reset(t, dstSchema)
		swoof(t, "-mask", good, "src", "dst", "users", "orders", "CompanyDetails", "untouched")
		checkMaskedCopy(t, dstSchema)
		if n := tableCount(t, dstSchema); n != 4 {
			t.Fatalf("dst has %d tables, want the 4 that were named", n)
		}
	})

	t.Run("no file", func(t *testing.T) {
		reset(t, dstSchema)
		swoof(t, "src", "dst", "users")
		if got := users(t, dstSchema); !reflect.DeepEqual(got, sourceUsers) {
			t.Fatalf("dst.users = %v\nsource = %v", got, sourceUsers)
		}
	})

	t.Run("a file that names none of the run's tables", func(t *testing.T) {
		reset(t, dstSchema)
		onlyElsewhere := writeMask(t, "elsewhere:\n  Secret: \"''\"\n")
		swoof(t, "-mask", onlyElsewhere, "src", "dst", "users")
		if got := users(t, dstSchema); !reflect.DeepEqual(got, sourceUsers) {
			t.Fatalf("dst.users = %v\nsource = %v", got, sourceUsers)
		}
	})

	t.Run("all to two destinations", func(t *testing.T) {
		reset(t, dstSchema, dst2Schema)
		swoof(t, "-all", "-mask", good, "src", "dst,dst2")
		for _, schema := range []string{dstSchema, dst2Schema} {
			checkMaskedCopy(t, schema)
			if got, want := selectText(t, "select*from`"+schema+"`.`elsewhere`"), [][]string{{"1", ""}}; !reflect.DeepEqual(got, want) {
				t.Errorf("%s.elsewhere = %v, want %v", schema, got, want)
			}
		}
	})

	t.Run("where reads the real values", func(t *testing.T) {
		reset(t, dstSchema)
		// Every masked Balance is 0, so a filter on the masked value would copy no rows.
		swoof(t, "-w", "`Balance`>15", "-mask", good, "src", "dst", "users")
		want := [][]string{maskedUsers[1], maskedUsers[2]}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.users = %v\nwant %v", got, want)
		}
	})

	t.Run("insert ignore", func(t *testing.T) {
		reset(t, dstSchema)
		swoof(t, "-n", "src", "dst", "users")
		run(t, "insert into`"+dstSchema+"`.`users`(`id`,`Email`,`Password`,`Balance`)values(1,'kept@example.com','kept',5.00)")
		swoof(t, "-insert-ignore", "-mask", good, "src", "dst", "users")
		want := [][]string{
			{"1", "kept@example.com", "kept", "5.00", "kept@example.com!"},
			maskedUsers[1],
			maskedUsers[2],
		}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.users = %v\nwant %v", got, want)
		}
	})

	t.Run("a masked decimal is never run as SQL on the destination", func(t *testing.T) {
		reset(t, dstSchema)
		// Written into the insert as it is, this text would make the
		// destination compute 0.50.
		subtraction := writeMask(t, "users:\n  Balance: \"'10.50 - 10'\"\n")
		swoof(t, "-mask", subtraction, "src", "dst_loose", "users")
		want := [][]string{{"10.50"}, {"10.50"}, {"10.50"}}
		if got := selectText(t, "select`Balance`from`"+dstSchema+"`.`users`order by`id`"); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.users Balance = %v, want %v", got, want)
		}
	})

	t.Run("no rows", func(t *testing.T) {
		reset(t, dstSchema)
		mask := writeMask(t, "users:\n  Password: \"if(`Password` is null, null, '')\"\n  Balance: \"0\"\nsecrets: no rows\n")
		swoof(t, "-mask", mask, "src", "dst", "users", "secrets")
		if got := users(t, dstSchema); !reflect.DeepEqual(got, maskedUsers) {
			t.Fatalf("dst.users = %v\nwant %v", got, maskedUsers)
		}
		if got := secrets(t, dstSchema); len(got) != 0 {
			t.Fatalf("dst.secrets = %v, want no rows", got)
		}
		if n := triggerCount(t, dstSchema, "secrets"); n != 1 {
			t.Fatalf("dst.secrets has %d triggers, want 1", n)
		}
	})

	t.Run("no rows with all", func(t *testing.T) {
		reset(t, dstSchema)
		mask := writeMask(t, goodMask+"secrets: no rows\n")
		swoof(t, "-all", "-mask", mask, "src", "dst")
		if got := secrets(t, dstSchema); len(got) != 0 {
			t.Fatalf("dst.secrets = %v, want no rows", got)
		}
		if n := triggerCount(t, dstSchema, "secrets"); n != 1 {
			t.Fatalf("dst.secrets has %d triggers, want 1", n)
		}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, maskedUsers) {
			t.Fatalf("dst.users = %v\nwant %v", got, maskedUsers)
		}
	})

	t.Run("no rows insert ignore", func(t *testing.T) {
		reset(t, dstSchema)
		swoof(t, "-n", "src", "dst", "secrets")
		run(t, "insert into`"+dstSchema+"`.`secrets`(`id`,`Secret`)values(9,'kept')")
		mask := writeMask(t, "secrets: no rows\n")
		swoof(t, "-insert-ignore", "-mask", mask, "src", "dst", "secrets")
		want := [][]string{{"9", "kept"}}
		if got := secrets(t, dstSchema); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.secrets = %v\nwant %v", got, want)
		}
	})

	t.Run("where is not read for no rows", func(t *testing.T) {
		reset(t, dstSchema)
		// Balance is a column of users. Reading this filter for secrets would stop the run.
		mask := writeMask(t, "secrets: no rows\n")
		swoof(t, "-w", "`Balance`>15", "-mask", mask, "src", "dst", "secrets", "users")
		if got := secrets(t, dstSchema); len(got) != 0 {
			t.Fatalf("dst.secrets = %v, want no rows", got)
		}
		want := [][]string{sourceUsers[1], sourceUsers[2]}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.users = %v\nwant %v", got, want)
		}
	})

	t.Run("n runs no expression", func(t *testing.T) {
		reset(t, dstSchema)
		notSQL := writeMask(t, "users:\n  Password: \"this is not sql(\"\n")
		swoof(t, "-n", "-mask", notSQL, "src", "dst", "users")
		if got := users(t, dstSchema); len(got) != 0 {
			t.Fatalf("dst.users = %v, want no rows", got)
		}
	})

	t.Run("v prints the expression", func(t *testing.T) {
		reset(t, dstSchema)
		out := swoof(t, "-v", "-mask", good, "src", "dst", "users")
		want := "(if(`Password` is null, null, ''))`Password`"
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %s\n%s", want, out)
		}
	})

	t.Run("a failed select does not print the real value", func(t *testing.T) {
		reset(t, dstSchema)
		// MySQL's error 1411 quotes the value that uuid_to_bin could not read.
		notUUID := writeMask(t, "users:\n  Password: \"sha2(uuid_to_bin(`Password`), 256)\"\n")
		for name, args := range map[string][]string{
			"in the mask's expression":         {"-mask", notUUID, "src", "dst", "users"},
			"in a -w that reads another table": {"-w", "`id`in(select length(uuid_to_bin(`Password`))from`users`)", "-mask", good, "src", "dst", "untouched"},
		} {
			t.Run(name, func(t *testing.T) {
				out := swoofFail(t, args...)
				if strings.Contains(out, "hash1") || strings.Contains(out, "hash3") {
					t.Errorf("output holds a real password\n%s", out)
				}
				if !strings.Contains(out, "1411") {
					t.Errorf("output missing the error number 1411\n%s", out)
				}
			})
		}
	})

	t.Run("a -mask that would be dropped stops the run", func(t *testing.T) {
		reset(t, dstSchema)
		for _, tc := range []struct {
			name     string
			args     []string
			contains string
		}{
			{"empty", []string{"-mask", "", "src", "dst", "users"}, "failed to get table masks"},
			{"given twice", []string{"-mask", good, "-mask", good, "src", "dst", "users"}, "give one mask file"},
			{"after the destination", []string{"-missing", "src", "dst", "-mask", good}, "flags go before the source"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if out := swoofFail(t, tc.args...); !strings.Contains(out, tc.contains) {
					t.Errorf("output missing %q\n%s", tc.contains, out)
				}
				if n := tableCount(t, dstSchema); n != 0 {
					t.Fatalf("dst has %d tables", n)
				}
			})
		}
	})

	t.Run("a file destination holds no real value", func(t *testing.T) {
		backup := filepath.Join(t.TempDir(), "backup")
		// holds reads every file of the backup for a text value, which is
		// written there as a hex literal.
		holds := func(value string) bool {
			found := false
			err := filepath.WalkDir(backup, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				f, err := os.Open(path)
				if err != nil {
					return err
				}
				defer f.Close()
				unzipped, err := gzip.NewReader(f)
				if err != nil {
					return err
				}
				content, err := io.ReadAll(unzipped)
				if err != nil {
					return err
				}
				if strings.Contains(strings.ToLower(string(content)), hex.EncodeToString([]byte(value))) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			return found
		}

		swoof(t, "src", "file:"+backup, "users")
		if !holds("hash1") {
			t.Fatal("the search found no real password in a backup made with no mask file")
		}
		// A run that was cut short leaves its files in this directory.
		if err := os.CopyFS(backup+".incomplete", os.DirFS(backup)); err != nil {
			t.Fatal(err)
		}
		swoof(t, "-mask", good, "src", "file:"+backup+"/", "users")
		if holds("hash1") {
			t.Fatal("the masked backup holds a real password")
		}
		if !holds("a@example.com") {
			t.Fatal("the masked backup holds no rows")
		}

		// A dry run leaves the backup where it is.
		swoof(t, "-dry-run", "-mask", good, "src", "file:"+backup, "users")
		if !holds("a@example.com") {
			t.Fatal("the backup is gone after a dry run")
		}
	})

	t.Run("bad files", func(t *testing.T) {
		reset(t, dstSchema)
		for _, tc := range []struct {
			name     string
			body     string
			missing  bool
			flags    []string
			contains []string
		}{
			{name: "missing", missing: true, contains: []string{"no such file"}},
			{name: "empty", contains: []string{"the file names no tables"}},
			{name: "unknown table", body: goodMask + "userz:\n  Password: \"''\"\n", contains: []string{"userz", "does not exist on the source connection"}},
			{name: "unknown column", body: "users:\n  Pasword: \"''\"\n", contains: []string{"Pasword", "does not exist on table"}},
			{name: "generated", body: "users:\n  Display: \"''\"\n", contains: []string{"is a generated column"}},
			{name: "wrong case column", body: "users:\n  password: \"''\"\n", contains: []string{"does not exist on table"}},
			{name: "wrong case table", body: "companydetails:\n  Value: \"''\"\n", contains: []string{"does not exist on the source connection"}},
			{name: "table named twice", body: "users:\n  Password: \"''\"\nusers:\n  Email: \"''\"\n", contains: []string{"already set in map"}},
			{name: "column named twice", body: "users:\n  Password: \"''\"\n  Password: \"'x'\"\n", contains: []string{"already set in map"}},
			{name: "second document", body: "users:\n  Email: \"''\"\n---\nusers:\n  Password: \"''\"\n", contains: []string{"more than one YAML document"}},
			{name: "empty expression", body: "users:\n  Password: ''\n", contains: []string{"has no expression"}},
			{name: "no columns", body: "users:\n", contains: []string{"names no columns"}},
			{name: "not no rows", body: "users: norows\n", contains: []string{"norows", "no rows", "column list"}},
			{name: "no rows unknown table", body: "missing: no rows\n", contains: []string{"missing", "does not exist on the source connection"}},
			{name: "columns and no rows", body: "users:\n  Password: \"''\"\nusers: no rows\n", contains: []string{"already set in map"}},
			{name: "empty column list", body: "secrets: {}\n", contains: []string{"names no columns"}},
			{name: "with -n", flags: []string{"-n"}, body: "users:\n  Pasword: \"''\"\n", contains: []string{"does not exist on table"}},
			{name: "with -dry-run", flags: []string{"-dry-run"}, body: "users:\n  Pasword: \"''\"\n", contains: []string{"does not exist on table"}},
			{name: "with -diff", flags: []string{"-diff"}, body: "users:\n  Pasword: \"''\"\n", contains: []string{"does not exist on table"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "masks.yaml")
				if !tc.missing {
					if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				out := swoofFail(t, append(tc.flags, "-mask", path, "src", "dst", "users")...)
				for _, text := range tc.contains {
					if !strings.Contains(out, text) {
						t.Errorf("output missing %q\n%s", text, out)
					}
				}
				if n := tableCount(t, dstSchema); n != 0 {
					t.Fatalf("dst has %d tables", n)
				}
			})
		}
	})

	t.Run("a source connection names the mask file", func(t *testing.T) {
		reset(t, dstSchema)
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, good),
			"dst": conn(dstSchema, ""),
		})
		swoof(t, "-c", file, "src", "dst", "users", "orders", "CompanyDetails", "untouched")
		checkMaskedCopy(t, dstSchema)
	})

	t.Run("the flag replaces the connection's file", func(t *testing.T) {
		reset(t, dstSchema)
		passwordOnly := writeMask(t, "users:\n  Password: \"''\"\n")
		balanceOnly := writeMask(t, "users:\n  Balance: \"0\"\n")
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, passwordOnly),
			"dst": conn(dstSchema, ""),
		})
		swoof(t, "-c", file, "-mask", balanceOnly, "src", "dst", "users")
		want := [][]string{
			{"1", "a@example.com", "hash1", "0.00", "a@example.com!"},
			{"2", "b@example.com", "NULL", "0.00", "b@example.com!"},
			{"3", "c@example.com", "hash3", "0.00", "c@example.com!"},
		}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, want) {
			t.Fatalf("dst.users = %v\nwant %v", got, want)
		}
	})

	t.Run("a connection mask file that does not exist", func(t *testing.T) {
		reset(t, dstSchema)
		missing := filepath.Join(t.TempDir(), "missing.yaml")
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, missing),
			"dst": conn(dstSchema, ""),
		})
		out := swoofFail(t, "-c", file, "src", "dst", "users")
		if !strings.Contains(out, "no such file") {
			t.Errorf("output missing %q\n%s", "no such file", out)
		}
		if n := tableCount(t, dstSchema); n != 0 {
			t.Fatalf("dst has %d tables", n)
		}

		swoof(t, "-c", file, "-mask", good, "src", "dst", "users")
		if got := users(t, dstSchema); !reflect.DeepEqual(got, maskedUsers) {
			t.Fatalf("dst.users = %v\nwant %v", got, maskedUsers)
		}
	})

	t.Run("a relative path is read from the connections file's folder", func(t *testing.T) {
		reset(t, dstSchema)
		connDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(connDir, "masks.yaml"), []byte(goodMask), 0o644); err != nil {
			t.Fatal(err)
		}
		file := writeConnections(t, connDir, map[string]connection{
			"src": conn(srcSchema, "masks.yaml"),
			"dst": conn(dstSchema, ""),
		})
		// The command's own folder has no masks.yaml, so a path read from
		// there would miss the file.
		cmd := command("-c", file, "src", "dst", "users")
		cmd.Dir = t.TempDir()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("swoof: %v\n%s", err, out)
		}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, maskedUsers) {
			t.Fatalf("dst.users = %v\nwant %v", got, maskedUsers)
		}
	})

	t.Run("a home path is read from the home folder", func(t *testing.T) {
		reset(t, dstSchema)
		homeDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(homeDir, "masks.yaml"), []byte(goodMask), 0o644); err != nil {
			t.Fatal(err)
		}
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, "~/masks.yaml"),
			"dst": conn(dstSchema, ""),
		})
		cmd := command("-c", file, "src", "dst", "users")
		cmd.Env = append(cmd.Env, "HOME="+homeDir, "USERPROFILE="+homeDir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("swoof: %v\n%s", err, out)
		}
		if got := users(t, dstSchema); !reflect.DeepEqual(got, maskedUsers) {
			t.Fatalf("dst.users = %v\nwant %v", got, maskedUsers)
		}
	})

	t.Run("a home path with no home folder stops the run", func(t *testing.T) {
		reset(t, dstSchema)
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, "~/masks.yaml"),
			"dst": conn(dstSchema, ""),
		})
		cmd := command("-c", file, "src", "dst", "users")
		cmd.Env = append(cmd.Env, "HOME=", "USERPROFILE=")
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("swoof: expected a non-zero exit\n%s", out)
		}
		for _, want := range []string{"failed to resolve the mask file", "~/masks.yaml"} {
			if !strings.Contains(string(out), want) {
				t.Errorf("output missing %q\n%s", want, out)
			}
		}
		if n := tableCount(t, dstSchema); n != 0 {
			t.Fatalf("dst has %d tables", n)
		}
	})

	t.Run("a mask on the destination changes nothing", func(t *testing.T) {
		reset(t, dstSchema)
		missing := filepath.Join(t.TempDir(), "missing.yaml")
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, ""),
			"dst": conn(dstSchema, missing),
		})
		swoof(t, "-c", file, "src", "dst", "users")
		if got := users(t, dstSchema); !reflect.DeepEqual(got, sourceUsers) {
			t.Fatalf("dst.users = %v\nsource = %v", got, sourceUsers)
		}
	})

	t.Run("a connections file that would drop a mask stops the run", func(t *testing.T) {
		reset(t, dstSchema)
		for _, tc := range []struct {
			name     string
			body     string
			contains string
		}{
			// The key is masks, not mask. Read loosely, the entry would have no mask file.
			{name: "mistyped key", body: "src:\n  schema: " + srcSchema + "\n  masks: " + good + "\n", contains: "masks"},
			{name: "second document", body: "src:\n  schema: " + srcSchema + "\n---\nsrc:\n  schema: " + srcSchema + "\n  mask: " + good + "\n", contains: "more than one YAML document"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				file := filepath.Join(t.TempDir(), "connections.yaml")
				if err := os.WriteFile(file, []byte(tc.body), 0o600); err != nil {
					t.Fatal(err)
				}
				out := swoofFail(t, "-c", file, "src", "dst", "users")
				for _, want := range []string{"failed to read the connections file", tc.contains} {
					if !strings.Contains(out, want) {
						t.Errorf("output missing %q\n%s", want, out)
					}
				}
				if n := tableCount(t, dstSchema); n != 0 {
					t.Fatalf("dst has %d tables", n)
				}
			})
		}
	})

	t.Run("the output names the mask file", func(t *testing.T) {
		reset(t, dstSchema)
		file := writeConnections(t, t.TempDir(), map[string]connection{
			"src": conn(srcSchema, good),
			"dst": conn(dstSchema, ""),
		})
		out := swoof(t, "-c", file, "src", "dst", "users")
		want := fmt.Sprintf("checking mask file %q...", good)
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}

		reset(t, dst2Schema)
		out = swoof(t, "-mask", good, "src", "dst2", "users")
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	})
}
