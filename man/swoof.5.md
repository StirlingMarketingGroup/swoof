swoof 5 "2026" swoof "File Formats"
===================================

## NAME

connections.yaml, aliases.yaml, masks.yaml - configuration files for swoof

## DESCRIPTION

**swoof**(1) reads optional YAML configuration files. The connections file and
the aliases file live in the per-user config directory resolved by Go's
`os.UserConfigDir()`: `$XDG_CONFIG_HOME/swoof` (or `$HOME/.config/swoof`) on
Linux, `$HOME/Library/Application Support/swoof` on macOS, and `%AppData%\swoof`
on Windows. Their locations can be overridden with the `-c` and `-a` flags
respectively. The mask file has no default place. It is named with `-mask`,
or with `mask` on a source connection. `-mask` replaces the connection's file
for that run.

## CONNECTIONS FILE

`connections.yaml` maps a short name to the details of a MySQL connection, so
commands can refer to `production` instead of a full DSN. Each entry supports
the following keys:

`user`
: MySQL user name.

`pass`
: MySQL password.

`host`
: Host, optionally with a port, e.g. `db.example.com:3307`.

`schema`
: Default database (schema) to use.

`params`
: A map of extra DSN parameters, passed through to the MySQL driver (for
example `maxAllowedPacket`).

`source_only`
: If true, the connection may only be used as a *source*. swoof refuses to use
it as a destination, guarding against accidental writes to, e.g., production.

`dest_only`
: If true, the connection may only be used as a *destination*.

`mask`
: Path of a mask file. Every run that reads from this connection applies the
file. A path that starts with `~/` is read from the home folder. An absolute
path is used as it is. Any other path is read from the folder that holds the
connections file. `-mask` replaces this file for the run. A `mask` on an entry
used as a destination is not read. A source given as a DSN has no entry, so
only `-mask` gives that run a mask file.

swoof stops on a key it does not know and on a name or key written twice, so a
mistyped key cannot go unseen. A file with more than one YAML document stops
it too.

Example:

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

## ALIASES FILE

`aliases.yaml` maps a short name to a list of tables, so a group of tables can
be referred to by one name. An alias entry may reference other aliases, which
are resolved recursively until only table names remain.

When a table argument is given, swoof first checks whether it matches an alias
key; if not, it is treated as a table name. Alias names must therefore not
collide with real table names.

Example:

    Products:
      - products
      - productlines
    Orders:
      - orders
      - orderdetails
      - customers
      - payments
    All:
      - Products
      - Orders

## MASK FILE

A mask file names columns to change as they leave the source, so the real value
never reaches the destination. For each table and column it names, swoof
selects the file's SQL expression in place of the column. A table written as
`no rows` is copied with its definition and triggers and no rows. A source
connection can name the file with `mask`. `-mask` replaces that file for the run.

Example:

    users:
      Password: "if(`Password` is null, null, '')"
    orders:
      Key: "unhex(sha2(concat('orders.Key', hex(`OrderID`)), 256))"
    companydetails:
      Value: "if(`Name` regexp '(?i)(secret|secretkey|token|apikey|password)$', '', `Value`)"
    secrets: no rows

Run it like this:

    swoof -all -mask masks.yaml production localhost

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

## SEE ALSO

**swoof**(1)

MySQL DSN format:
<https://github.com/go-sql-driver/mysql#dsn-data-source-name>
