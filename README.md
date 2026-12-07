# Swoof

[![Go Reference](https://pkg.go.dev/badge/github.com/StirlingMarketingGroup/swoof.svg)](https://pkg.go.dev/github.com/StirlingMarketingGroup/swoof)
[![Go Report Card](https://goreportcard.com/badge/github.com/StirlingMarketingGroup/swoof)](https://goreportcard.com/report/github.com/StirlingMarketingGroup/swoof)
[![Release](https://img.shields.io/github/v/release/StirlingMarketingGroup/swoof?logo=github)](https://github.com/StirlingMarketingGroup/swoof/releases)
[![Go Version](https://img.shields.io/badge/go-1.24+-00ADD8?logo=go)](https://go.dev/dl/)

Just swoof it in. Ultra fast MySQL table importer.

![Swoof](swoof.gif)

This still uses MySQL commands to do the importing, so it wont be as quick as, say, the Percona xtra-backup tool, but because it uses queries, this will work across a broad range of MySQL versions.

Also, `swoof` doesn't import tables over top of existing tables like `mysqldump` does, but instead writes to a temp table, and once completed, drops and renames the temp table to match the original, so long imports don't interfere with working on your dev system.

---

## Dependencies

You will need Golang, which you can get from here <https://golang.org/doc/install>.

## Installing

All you need to download, build, and install is the following command:

```shell
go install github.com/StirlingMarketingGroup/swoof@v1.10.0
```

If you already have `$GOPATH/bin` in your path, this should be all you need! If you don't though, you can add this to to your `~/.bashrc` or `~/.zshrc` or whatever file your shell runs on login.

```shell
export GOPATH=$HOME/go # if you don't already have a GOPATH set
export PATH=$PATH:$GOPATH/bin
```

After installing, run `swoof init` to set up the man pages and shell completions and to pre-warm the completion caches:

```shell
swoof init
```

`swoof init` installs system-wide when run as root, otherwise offers to use `sudo` and falls back to a per-user install. It detects your installed shells (bash, zsh, fish); pass `--shell bash,zsh` to limit them, `--user`/`--system` to force a scope, or `--no-cache` to skip cache pre-warming.

### Shell completions

Completions cover flags, connection names, alias names, and table names. Table names come from a per-connection cache (1h TTL) that is warmed automatically on every real run and by `swoof init`; refresh it manually anytime with:

```shell
swoof -refresh-completions
```

You can also print a completion script or man page directly (useful when installing by hand):

```shell
swoof completion zsh > ~/.zfunc/_swoof
swoof man > swoof.1
```

### Prebuilt packages

Each [release](https://github.com/StirlingMarketingGroup/swoof/releases) ships prebuilt binaries plus `.deb`, `.rpm`, and `.apk` packages for Linux. The packages install the binary along with the man pages (`man swoof`, `man 5 swoof`) and shell completions for bash, zsh, and fish — so you don't need `swoof init` when installing from a package.

```shell
# Debian/Ubuntu
sudo dpkg -i swoof_*_linux_amd64.deb

# Fedora/RHEL
sudo rpm -i swoof_*_linux_amd64.rpm
```

## Docker Alternative

For those who use Docker for everything:

```shell
docker build -t swoof .
docker run --rm swoof [flags] [source] [destination]
# This example volume mount is to demonstrate the correct path in the container:
docker run --rm -v ./connections.yaml://.config/swoof/connections.yaml swoof
```

## Usage

```shell
swoof [flags] 'user:pass@(host)/dbname' 'user:pass@(host)/dbname' table1 table2 table3
# or, with a connections file
swoof [flags] production localhost table1 table2 table3
```

### Multiple Destinations

You can import to multiple destinations at once by comma-separating them:

```shell
swoof production localhost,staging table1 table2 table3
# or with DSNs
swoof 'user:pass@(host)/dbname' 'user:pass@(host1)/db,user:pass@(host2)/db' table1 table2
```

Source data is read only once and fanned out to all destinations in parallel, so this is significantly faster than running swoof multiple times. DDL operations (table creation, constraints, triggers) and functions/views/procedures are also queried from the source once and applied to all destinations.

You can mix destination types freely — database connections, named connections, `file:` paths, and `clipboard` can all appear in the same comma-separated list.

### Wildcard tables

Table arguments accept glob patterns, so you can target batches without typing each name. Wrap the pattern in quotes so your shell does not expand it locally. `*` matches any number of characters, `?` matches a single character, and patterns are resolved against base tables on the source connection.

```shell
swoof production localhost 'reports_*' 'audit_20??'
```

If a pattern does not match anything, `swoof` stops with an error rather than silently continuing.

### Filtering rows with WHERE

The `-w` flag lets you filter which rows are copied from the source. This is useful for syncing targeted slices of very large tables without pulling everything.

```shell
# Only sync recent rows
swoof -w "Created > '2025-01-01'" prod localhost orders

# Sync rows referenced by a local table
swoof -w "PageRequestID in (select PageRequestID from quoterequests)" prod localhost pagerequests
```

The full table structure (schema, triggers, constraints) is always synced — only the row data is filtered. The progress bar count also respects the filter.

If you use `-w` with multiple tables, the same WHERE clause is applied to all of them, so make sure the referenced columns exist on each table.

### Fixing schema drift

A dev database can fall behind prod even when no table is missing. `-diff` shows what differs, and `-drifted` selects those tables for import:

```sh
swoof -diff prod localhost
swoof -missing -drifted prod localhost
```

- `-drifted` re-imports each selected table with its rows. Add `-missing` to import the tables the destination lacks as well.
- `-n` with `-drifted` replaces those tables with empty ones.
- `-w` with `-drifted` keeps only the matching rows.
- `-insert-ignore` can't be combined with `-drifted`, because it keeps the existing table definition.
- `-drifted` covers tables only. `-funcs`, `-views`, and `-procs` import all of their objects, or only the missing ones when `-missing` is also set.

### Flags

Flags go before the source. swoof stops when an argument after the source starts with `-`.

- `-c` your connections file (default `~/.config/swoof/connections.yaml` on Linux, more info below)
- `-a` your alises file (default `~/.config/swoof/aliases.yaml` on Linux, more info below)
- `-all` grabs all tables, specified tables/aliases are ignored (default false)
- `-diff` / `-d` lists the tables, views, functions, and procedures missing from the destination, plus the tables that exist on both sides with a different definition, then exits without making changes (requires a single database destination). It names each column, index, foreign key, and trigger that differs. It ignores column order, comments, table options, check constraints, and AUTO_INCREMENT counter values
- `-missing` / `-m` selects only the objects missing from the destination — like `-all`, but filtered to what the destination lacks (tables always; funcs/views/procs when their flags are also set)
- `-drifted` selects only the tables that exist on both sides with a different definition. See [Fixing schema drift](#fixing-schema-drift)
- `-funcs` imports all functions after tables
- `-views` imports all views after tables and functions
- `-procs` imports all procedures after tables, functions, and views
- `-n` drop/create tables and triggers only, without importing data
- `-p` prefix of the temp table used for initial creation before the swap and drop (default `_swoof_`)
- `-r` value
    max rows buffer size. Will have this many rows downloaded and ready for importing, or in Go terms, the channel size used to communicate the rows (default 10000)
- `-t` value
    max concurrent tables at the same time (default 4)
- `-v` writes all queries to stdout (default false)
- `-w` optional WHERE clause to filter rows from the source (e.g. `-w "Created > '2025-01-01'"`)
- `-mask` your mask file. For each table and column it names, swoof selects the file's SQL expression in place of the column, so the real value never leaves the source. A table written as `no rows` is copied with its definition and triggers and no rows. A source connection can name the file, and `-mask` replaces that file for the run (no default, more info below)
- `-no-progress` disables the progress bar (default false)
- `-skip-count` skips the count query that is used to determine the number of rows in the table. This is useful when the table is very large and the count query is slow. (default false)

### Using a connections file

You can use a `connections.yaml` file that looks like this to describe preset connections for easier use

```yaml
production:
  user: root
  pass: super secret password
  host: my-live.db:3307
  schema: cooldb
  source_only: true
  mask: ~/work/masks.yaml
localhost:
  user: root
  pass: correct horse battery staple
  host: 127.0.0.1
  schema: cooldb
  dest_only: true
  params:
    maxAllowedPacket: 1048576
```

You can also set `source_only` and `dest_only` per connection to make sure that accidental use of a source connection, like a production server, doesn't get written to by mistake.

A source connection can name a mask file with `mask`. Every run that reads from that connection applies the file. A path that starts with `~/` is read from the home folder. An absolute path is used as it is. Any other path is read from the folder that holds the connections file. `-mask` replaces the connection's file for that run, and the connection's file is not read. A `mask` on an entry used as a destination is not read. A source given as a DSN has no entry, so only `-mask` gives that run a mask file. swoof stops on a key it does not know and on a name or key written twice, so a mistyped `mask` cannot go unseen. A file with more than one YAML document stops it too.

This file is located using Golangs `os.UserConfigDir()`.

> On Unix systems, it returns $XDG_CONFIG_HOME as specified by <https://specifications.freedesktop.org/basedir-spec/basedir-spec-latest.html> if non-empty, else $HOME/.config. On Darwin, it returns $HOME/Library/Application Support. On Windows, it returns %AppData%. On Plan 9, it returns $home/lib.

If you run `swoof` with no arguments, it will list the default on your system under the flag descriptions. You can specify your own location with the `-c` flag.

### Using an aliases files

You can use a `aliases.yaml` file that looks like this to describe sets of tables

```yaml
Products:
  - products
  - productlines
Orders:
  - orders
  - orderdetails
  - products
  - productlines
  - customers
  - payments
All:
  - Products
  - Orders
```

the cli works just as usual. The program checks if the key passed is one of the keys in the aliases file and then checks if its a table. So make sure that your aliases do not match your table names!

Also, Aliases can use other aliases which resolve until all of the aliases become just the table names.

### Masking columns

Use a mask file when the destination is less trusted than the source. For each table and column the file names, swoof selects the file's SQL expression in place of the column, so the real value never leaves the source. A table written as `no rows` is copied with its definition and triggers and no rows. A source connection can name the file. `-mask` replaces that file for the run.

```yaml
users:
  Password: "if(`Password` is null, null, '')"
orders:
  Key: "unhex(sha2(concat('orders.Key', hex(`OrderID`)), 256))"
companydetails:
  Value: "if(`Name` regexp '(?i)(secret|secretkey|token|apikey|password)$', '', `Value`)"
secrets: no rows
```

```shell
swoof -all -mask masks.yaml production localhost
```

- The expression runs on the source, in the row select, under the column's own name. It can read the row's other columns. It must return a value of the column's type.
- Write each expression as a quoted YAML string. To blank a column, write `"''"`. To set it to NULL, write `"null"`. A bare `''` or `null` is an empty YAML value, and swoof stops on it. A table with nothing after it stops the run too.
- swoof checks the whole file against the source before it opens a destination. The run stops when `-mask` is given twice or with no file name, or when the file is missing or empty, holds more than one YAML document, names a table or a column twice, names a table or a column the source does not have, names a generated column, gives a column no expression, or writes a table as anything other than a column list or `no rows`. Names must match the source exactly, letter case included.
- An entry for a table that this run does not copy changes nothing, so one file can serve every run.
- It works with `-w`, `-insert-ignore`, `-all` and more than one destination. `-w` filters on the real values, and is not read for a `no rows` table. `-n` and `-dry-run` copy no rows, so they run no expression.
- `-insert-ignore` adds rows and changes none. A row the destination already holds keeps its values, so use a destination that was never filled without the mask file. Nothing is inserted into a `no rows` table, and rows the destination already holds stay.
- A column mask changes row values only. swoof copies table definitions, triggers, views, functions and procedures as they are.
- A mask covers the table it names. Another table that holds the same value needs its own entry.
- `-v` prints the select with the expressions in it.
- When a row count or a row select fails in a run with a mask file, swoof prints the MySQL error's number without its message, because the message can quote a row's real value. `-v` prints the select, so you can run it yourself.
- A column with a unique key needs an expression that stays unique, such as one made from the row's ID.
- The expression runs for every row, so a heavy one slows the read on the source.

### DSN (Data Source Name)

Source and destination strings can also be DSNs. The Data Source Name has a common format, like e.g. [PEAR DB](http://pear.php.net/manual/en/package.database.db.intro-dsn.php) uses it, but without type-prefix (optional parts marked by squared brackets):

```shell
[username[:password]@][protocol[(address)]]/dbname[?param1=value1&...&paramN=valueN]
```

A DSN in its fullest form:

```shell
username:password@protocol(address)/dbname?param=value
```

Except for the databasename, all values are optional. So the minimal DSN is:

```shell
/dbname
```

If you do not want to preselect a database, leave `dbname` empty:

```shell
/
```

This has the same effect as an empty DSN string:

```shell
```

Using the DSN you can also tweak the packet size that's used. If you're running into deadlock issues or other issues, you can try to tune the packet size down by setting the packet size in the DSN like so.

#### `maxAllowedPacket`

```shell
Type:          decimal number
Default:       4194304
```

Max packet size allowed in bytes. The default value is 4 MiB and should be adjusted to match the server settings. `maxAllowedPacket=0` can be used to automatically fetch the `max_allowed_packet` variable from server *on every connection*.

You can read more about DSNs here <https://github.com/go-sql-driver/mysql#dsn-data-source-name>.

## Copy to Clipboard

Swoof can also export SQL directly to your system clipboard by using clipboard as the destination:

```shell
swoof -n prod clipboard users
```

This works like a file export but writes the SQL output to your clipboard instead of the filesystem. It's useful for quickly inspecting or pasting table contents elsewhere without creating intermediate files.

- The clipboard integration uses golang.design/x/clipboard, which supports macOS, Windows, and Linux (with X11 or Wayland).
- The output is uncompressed plain SQL.
- Only one table at a time is supported when clipboard is the destination.

Notice that the `-n` flag is used to skip the data import, so you can use this to get the table structure without the data.

## Local Backups

Swoof can also be used as a local backup tool by writing `*.sql` files to a specified directory instead of exporting data to another database. This is particularly useful for creating backups that can be stored locally or transferred to external storage.

Example:

```shell
swoof -skip-count prod file:../dump users
```

- `-skip-count` flag is used to skip the count query that is used to determine the number of rows in the table. This is useful when the table is very large and the count query is slow.
- `prod` is the connection name in the `connections.yaml` file.
- `file:../dump` is the directory where the `*.sql` files will be written.
- `users` is the table name.
- *.sql files will be written to `../dump/tables/users/` and will actually be `*.sql.gz` files to save space.

This will create a set of folders in the `../dump` including `../dump/tables/users/`, and inside that folder will be the `*.sql.gz` files for the table.

![Local Backup Example](local-backup.png)

### Restoring

At the time of writing, swoof doesn't have a restore feature, but the sql files are to be executed in numerical order, starting with the tables first, then any procs, views, and funcs. You should be able to use the following command to restore a specific table:

```shell
zcat ../dump/tables/users/*.sql.gz | mysql -u username -p database_name
```

Future versions of swoof may include a restore feature that will do this for you.
