package main

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	dynamicstruct "github.com/Ompluscator/dynamic-struct"
	mysql "github.com/StirlingMarketingGroup/cool-mysql"
	"github.com/cenkalti/backoff/v5"
	"github.com/fatih/color"
	"github.com/gen2brain/beeep"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/pkg/errors"
	"github.com/posener/cmd"
	"golang.design/x/clipboard"
	"golang.org/x/mod/semver"
	"golang.org/x/sync/errgroup"
	"golang.org/x/term"
)

const modulePath = "github.com/StirlingMarketingGroup/swoof"

var (
	version    = ""
	confDir, _ = os.UserConfigDir()
)

var (
	root = cmd.New()

	aliasesFiles = root.String("a", confDir+"/swoof/aliases.yaml", "your aliases file")

	connectionsFile = root.String("c", confDir+"/swoof/connections.yaml", "your connections file")

	skipData = root.Bool("n", false, "drop/create tables and triggers only, without importing data")

	threads = root.Int("t", 4, "max concurrent tables at the same time, import stability may vary wildly between servers while increasing this")

	all = root.Bool("all", false, "grabs all tables, specified tables are ignored")

	insertIgnoreInto = root.Bool("insert-ignore", false, "inserts into the existing table without overwriting the existing rows")

	dryRun = root.Bool("dry-run", false, "doesn't actually execute any queries that have an effect")

	verbose = root.Bool("v", false, "writes all queries to stdout")

	funcs = root.Bool("funcs", false, "imports all functions after tables")

	views = root.Bool("views", false, "imports all views after tables and funcs")

	procs = root.Bool("procs", false, "imports all stored procedures after tables, funcs, and views")

	noProgressBars = root.Bool("no-progress", false, "disables the progress bars")

	showVersion = root.Bool("version", false, "prints the version and exits")

	skipCount = root.Bool("skip-count", false, "skips the count query for each table, which can be slow for large tables")

	refreshCompletions = root.Bool("refresh-completions", false, "refreshes the cached table lists used for shell completion for every source-capable named connection, then exits")

	diffLong  = root.Bool("diff", false, "lists objects missing from the destination and tables that differ from the source, then exits")
	diffShort = root.Bool("d", false, "alias for -diff")

	missingLong  = root.Bool("missing", false, "selects only the objects missing from the destination (like -all, but filtered to what the destination lacks)")
	missingShort = root.Bool("m", false, "alias for -missing")

	drifted = root.Bool("drifted", false, "selects only the tables that exist on both sides with a different definition; combine with -missing to select both")

	// not entirely sure how much this really affects performance,
	// since the performance bottleneck is almost guaranteed to be writing
	// the rows to the source
	rowBufferSize = root.Int("r", 10_000, "max rows buffer size. Will have this many rows downloaded and ready for importing")

	whereClause = root.String("w", "", "optional WHERE clause to filter rows from the source table (e.g. \"ID > 1000\")")

	tempTablePrefix = root.String("p", "_swoof_", "prefix of the temp table used for initial creation before the swap and drop")

	args = root.Args("source, dest, tables", "source, dest, tables, ex:\n"+
		"swoof [flags] 'user:pass@(host)/dbname' 'user:pass@(host)/dbname' table1 table2 table3\n\n"+
		"see: https://github.com/go-sql-driver/mysql#dsn-data-source-name\n\n"+
		"Or, optionally, you can use your connections in your connections file like so:\n\n"+
		"swoof [flags] production localhost table1 table2 table3\n\n"+
		"Multiple destinations can be comma-separated:\n\n"+
		"swoof [flags] production localhost,staging table1 table2 table3")
)

// maskFile is the -mask value, and nil when the flag is not given. A string
// flag can't tell "not given" from "given empty", and it keeps the last of two
// values. Either way a run would copy values its operator asked to mask.
var maskFile *string

func init() {
	(*flag.FlagSet)(root.FlagSet).Func("mask", "your mask `file`: for each table and column it names, the row select reads the file's SQL expression in place of the column, so the real value never leaves the source. A table written as \"no rows\" is copied with its definition and triggers and no rows. A source connection can name the file, and -mask replaces that file for the run", func(file string) error {
		if maskFile != nil {
			return stderrors.New("give one mask file")
		}
		maskFile = &file
		return nil
	})
}

var definerRegexp = regexp.MustCompile(`\sDEFINER\s*=\s*[^ ]+`)

func maybeReportNewVersion() {
	module, current := moduleVersion()
	if module == "" || current == "" {
		return
	}
	if strings.Contains(strings.ToLower(current), "dev") {
		return
	}

	currentSemver := ensureSemverPrefix(current)

	goBin, err := exec.LookPath("go")
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, goBin, "list", "-m", "-u", "-json", fmt.Sprintf("%s@%s", module, currentSemver))
	cmd.Dir = os.TempDir()
	cmd.Env = append(os.Environ(), "GO111MODULE=on", "GOWORK=off")
	cmd.Stderr = io.Discard

	out, err := cmd.Output()
	if err != nil {
		return
	}

	var info struct {
		Update *struct {
			Version string `json:"Version"`
		} `json:"Update"`
	}
	if err := json.Unmarshal(out, &info); err != nil {
		return
	}

	if info.Update == nil || info.Update.Version == "" {
		return
	}

	latestRaw := info.Update.Version
	if !isNewerVersion(latestRaw, current) {
		return
	}

	label := color.New(color.FgHiYellow).Sprint("\n⚠ update available")
	newVersion := color.New(color.FgHiGreen).Add(color.Bold).Sprintf("swoof %s", latestRaw)
	fmt.Fprintf(os.Stderr, "%s: %s is available!\nhttps://github.com/StirlingMarketingGroup/swoof/releases/latest\n\n", label, newVersion)
}

func moduleVersion() (string, string) {
	if version != "" {
		return modulePath, version
	}

	info, ok := debug.ReadBuildInfo()
	if !ok {
		return modulePath, ""
	}

	module := info.Main.Path
	if module == "" {
		module = modulePath
	}

	if info.Main.Version == "" || info.Main.Version == "(devel)" {
		return module, ""
	}

	return module, info.Main.Version
}

func isNewerVersion(latest, current string) bool {
	latestSemver := ensureSemverPrefix(latest)
	currentSemver := ensureSemverPrefix(current)

	if !semver.IsValid(latestSemver) || !semver.IsValid(currentSemver) {
		return false
	}

	return semver.Compare(latestSemver, currentSemver) > 0
}

// Called before the TUI starts so it stays in scrollback after tview's
// alt-screen tears down.
func printTitle() {
	_, current := moduleVersion()
	if current == "" {
		current = "dev"
	}
	labelGreen := color.New(color.FgHiGreen).Add(color.Bold).SprintFunc()
	value := color.New(color.FgHiWhite).SprintFunc()
	dim := color.New(color.FgHiBlack).SprintFunc()
	fmt.Printf("%s %s\n", labelGreen("swoof"), value(current))
	fmt.Printf("%s\n", dim(fmt.Sprintf("Copyright © %d Stirling Marketing Group", time.Now().Year())))
	fmt.Printf("%s\n", dim("Licensed under MIT"))
}

func printRunHeader(source string, destinations []string, tables []string) {
	printRunSummaryLabels(source, destinations, tables)
	if len(tables) == 0 {
		return
	}
	fmt.Println()
	printTableColumns(tables)
	fmt.Println()
}

// Split from the table list so the post-TUI summary can place the labels
// below the names (different ordering than non-TUI's printRunHeader).
func printRunSummaryLabels(source string, destinations []string, tables []string) {
	labelCyan := color.New(color.FgHiCyan).SprintFunc()
	value := color.New(color.FgHiWhite).SprintFunc()

	fmt.Printf("%s %s\n", labelCyan("source:       "), value(source))

	destLabel := "destination:  "
	if len(destinations) > 1 {
		destLabel = "destinations:"
	}
	fmt.Printf("%s %s\n", labelCyan(destLabel), value(strings.Join(destinations, ", ")))

	if len(tables) == 0 {
		fmt.Printf("%s %s\n", labelCyan("tables:       "), value("none"))
		return
	}
	fmt.Printf("%s %s\n", labelCyan("tables:       "), value(fmt.Sprintf("%d total", len(tables))))
}

func printTableColumns(tables []string) {
	const indent = 2
	const gutter = 2
	indentStr := strings.Repeat(" ", indent)
	colorize := color.New(color.FgHiWhite).SprintFunc()

	longest := 0
	for _, t := range tables {
		if len(t) > longest {
			longest = len(t)
		}
	}

	width, _, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil || width-indent < longest {
		for _, t := range tables {
			fmt.Printf("%s%s\n", indentStr, colorize(t))
		}
		return
	}

	colWidth := longest + gutter
	cols := max((width-indent+gutter)/colWidth, 1)
	cols = min(cols, len(tables))
	rows := (len(tables) + cols - 1) / cols

	for r := range rows {
		fmt.Print(indentStr)
		actualCols := 0
		for c := range cols {
			if c*rows+r < len(tables) {
				actualCols++
			}
		}
		for c := range actualCols {
			name := tables[c*rows+r]
			if c < actualCols-1 {
				fmt.Print(colorize(fmt.Sprintf("%-*s", colWidth, name)))
			} else {
				fmt.Print(colorize(name))
			}
		}
		fmt.Println()
	}
}

// Best-effort: silently no-ops where beeep can't reach a notification
// service (SSH-to-headless, CI, etc.).
func notifyDesktop(title, message string) {
	// Otherwise the notification daemon shows beeep's "DefaultAppName".
	beeep.AppName = "swoof"
	_ = beeep.Notify(title, message, "")
}

func printSetupStatus(msg string) {
	prefix := color.New(color.FgHiBlack).Sprint("→")
	fmt.Fprintf(os.Stderr, "%s %s\n", prefix, msg)
}

func ensureSemverPrefix(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return v
	}
	switch v[0] {
	case 'v':
		return v
	case 'V':
		return "v" + v[1:]
	}
	return "v" + v
}

func main() {
	// Reserved subcommands (completion helpers, init, man) run before the
	// normal flag parser and without the startup banner.
	if dispatchSubcommand() {
		return
	}

	start := time.Now()

	// parse our command line arguments and make sure we
	// were given something that makes sense
	root.ParseArgs(os.Args...)

	if *refreshCompletions {
		refreshAllConnections(*connectionsFile, refreshTimeout)
		os.Exit(0)
	}

	if *showVersion {
		_, current := moduleVersion()
		if current == "" {
			current = "unknown"
		}
		fmt.Println(current)
		os.Exit(0)
	}

	printTitle()
	maybeReportNewVersion()

	if len(*args) < 2 {
		root.Usage()
		os.Exit(1)
	}

	// Flag parsing stops at the source, so a flag typed after it is read as a
	// table name, and -missing and -drifted read no table names at all. A
	// -mask there would be dropped and the run would copy the real values.
	for _, arg := range *args {
		if strings.HasPrefix(arg, "-") {
			slog.Error("flags go before the source", "argument", arg)
			os.Exit(1)
		}
	}

	diffMode := *diffLong || *diffShort
	missingMode := *missingLong || *missingShort
	driftedMode := *drifted

	if *skipData {
		*noProgressBars = true
	}

	// The TUI is the primary rendering path. It's disabled when the user
	// explicitly asks for plain output (-no-progress), when -verbose is set
	// (every query would flood the log pane), when stdout is not a TTY
	// (piping / redirection), or in the report-only -diff mode.
	useTUI := !*noProgressBars && !*verbose && !diffMode && term.IsTerminal(int(os.Stdout.Fd()))
	if !useTUI {
		*skipCount = true
	}

	// guard channel of structs makes sure we can easily block for
	// running only a max number of goroutines at a time
	var guard = make(chan struct{}, *threads)

	sourceDSN := (*args)[0]
	sourceFriendly := sourceDSN
	destDSNs := strings.Split((*args)[1], ",")
	destFriendlyNames := make([]string, 0, len(destDSNs))
	for _, raw := range destDSNs {
		destFriendlyNames = append(destFriendlyNames, strings.TrimSpace(raw))
	}

	// TUI starts before connection work so progress lands in the log pane.
	// setupStatuses captures messages for post-TUI scrollback replay —
	// alt-screen output is otherwise lost on teardown.
	var u *ui
	var setupStatuses []string
	if useTUI {
		var uiErr error
		u, uiErr = newUI(sourceFriendly, destFriendlyNames)
		if uiErr != nil {
			slog.Error("failed to start TUI", "error", uiErr)
			os.Exit(1)
		}
		defer u.Stop()
		log.SetOutput(u.LogWriter())
		go u.Run()
	}

	setupStatus := func(msg string) {
		if useTUI {
			setupStatuses = append(setupStatuses, msg)
			slog.Info(msg)
		} else {
			printSetupStatus(msg)
		}
	}

	// For post-newUI setup-phase os.Exits — tears down the TUI first so the
	// error lands on the user's terminal. Worker-phase errors use u.Fatal.
	fatalSetup := func(msg string, args ...any) {
		if u != nil {
			u.Stop()
		}
		log.SetOutput(os.Stderr)
		slog.Error(msg, args...)
		os.Exit(1)
	}

	blue := color.New(color.FgBlue).SprintFunc()
	red := color.New(color.FgRed).SprintFunc()

	// lookup connection information in the users config file
	// for much easier and shorter (and probably safer) command usage
	connections, err := getConnections(*connectionsFile)
	// A run with DSNs needs no connections file. Any other error would drop
	// the entries, and with them a source's mask file.
	if err != nil && !stderrors.Is(err, os.ErrNotExist) {
		fatalSetup("failed to read the connections file", "error", err, "connectionsFile", *connectionsFile)
	}

	// The flag's file, including an empty one, replaces the connection's.
	// An empty -mask stops the run, so it must not fall through to the entry.
	runMaskFile := maskFile

	// resolve source connection name
	if connections != nil {
		if c, ok := connections[sourceDSN]; ok {
			if c.DestOnly {
				fatalSetup("source use is not allowed by config", "source", sourceDSN)
			}
			if runMaskFile == nil && c.Mask != "" {
				file, err := maskPath(filepath.Dir(*connectionsFile), c.Mask)
				if err != nil {
					fatalSetup("failed to resolve the mask file", "error", err, "mask", c.Mask, "source", sourceFriendly)
				}
				runMaskFile = &file
			}

			sourceDSN = connectionToDSN(c)
		}
	}

	// Anchor the source session to UTC so SHOW CREATE TABLE emits timestamp
	// defaults (e.g. TIMESTAMP's 2038-01-19 03:14:07.999999 max) in UTC rather
	// than rendered into whatever tz the server defaulted to.
	sourceDSN, err = ensureUTCSession(sourceDSN)
	if err != nil {
		fatalSetup("failed to apply UTC session tz to source DSN", "error", err)
	}

	// Stop the source server from killing a streaming read conn when dest
	// backpressure stalls our TCP read side.
	sourceDSN, err = ensureLongSourceStream(sourceDSN)
	if err != nil {
		fatalSetup("failed to apply net_write_timeout to source DSN", "error", err)
	}

	// source connection is the first argument
	// this is where our rows are coming from
	setupStatus(fmt.Sprintf("connecting to source %q...", sourceFriendly))
	src, err := mysql.NewFromDSN(sourceDSN, sourceDSN)
	if err != nil {
		fatalSetup("failed to create source connection", "error", err, "sourceDSN", sourceDSN)
	}

	src.DisableUnusedColumnWarnings = true

	// Opportunistically refresh the completion table cache for named source
	// connections, so shell completion stays warm from real usage at no cost.
	if _, ok := connections[sourceFriendly]; ok {
		warmTableCacheAsync(src, sourceFriendly)
	}

	if *verbose {
		src.Log = func(detail mysql.LogDetail) {
			slog.Info(fmt.Sprintf("%s %s", blue("src:"), detail.Query))
		}
	}

	logFnSrc := src.Log
	src.Log = func(detail mysql.LogDetail) {
		if logFnSrc != nil {
			logFnSrc(detail)
		}
	}

	// Checked before any destination is opened, so a bad mask file stops the
	// run with nothing touched.
	var masks tableMasks
	if runMaskFile != nil {
		setupStatus(fmt.Sprintf("checking mask file %q...", *runMaskFile))
		masks, err = getTableMasks(*runMaskFile, src)
		if err != nil {
			fatalSetup("failed to get table masks", "error", err, "maskFile", *runMaskFile)
		}
	}

	// resolve and create all destination connections upfront so that
	// each table's data is read from the source only once and fanned
	// out to every destination in parallel
	type destInfo struct {
		db          *mysql.Database
		isPath      bool
		isClipboard bool
		clipboard   *bytes.Buffer
	}

	var dsts []destInfo
	seenDestKeys := make(map[string]string)
	for _, rawDSN := range destDSNs {
		destDSN := strings.TrimSpace(rawDSN)
		friendlyName := destDSN

		destIsPath := strings.HasPrefix(destDSN, "file:")
		destIsClipboard := strings.EqualFold(destDSN, "clipboard")

		setupStatus(fmt.Sprintf("opening destination %q...", friendlyName))

		// resolve destination connection name
		if connections != nil && !destIsPath && !destIsClipboard {
			if c, ok := connections[destDSN]; ok {
				if c.SourceOnly {
					fatalSetup("destination use is not allowed by config", "destination", destDSN)
				}

				if c.Params == nil {
					c.Params = make(map[string]string)
				}

				// we will disable foreign key checks on the destination
				// since we are importing more than one table at a time,
				// otherwise we *will* get errors about foreign key constraints
				if _, ok := c.Params["foreign_key_checks"]; !ok {
					c.Params["foreign_key_checks"] = "0"
				}

				destDSN = connectionToDSN(c)
			}
		}

		// warn when two destinations resolve to the same physical target, since
		// concurrent writes would collide on the shared temp table
		var dedupeKey string
		switch {
		case destIsPath:
			dedupeKey = "file:" + strings.TrimPrefix(destDSN, "file:")
		case destIsClipboard:
			dedupeKey = "clipboard"
		default:
			if cfg, parseErr := mysqldriver.ParseDSN(destDSN); parseErr == nil {
				dedupeKey = cfg.User + "@" + cfg.Addr + "/" + cfg.DBName
			} else {
				dedupeKey = destDSN
			}
		}
		if prev, ok := seenDestKeys[dedupeKey]; ok {
			label := color.New(color.FgHiYellow).Sprint("⚠ duplicate destination")
			fmt.Fprintf(os.Stderr, "%s: %q resolves to the same target as %q; concurrent writes will collide on the temp table\n", label, friendlyName, prev)
		} else {
			seenDestKeys[dedupeKey] = friendlyName
		}

		var db *mysql.Database
		var clipboardBuf *bytes.Buffer
		if destIsPath {
			// Cleaned so a trailing slash can't put the staging directory
			// inside the directory it replaces.
			name := filepath.Clean(strings.TrimPrefix(destDSN, "file:"))

			// A dry run writes no file, so it has nothing to stage or swap in.
			if _, err := os.Stat(name); err == nil && !*dryRun {
				incompleteName := name + ".incomplete"
				oldName := name + ".old"
				finalName := name
				name = incompleteName
				// A run that was cut short leaves this directory behind, and the
				// writer appends to the files it finds there.
				if err := os.RemoveAll(incompleteName); err != nil {
					fatalSetup("failed to remove incomplete directory", "error", err, "directory", incompleteName)
				}
				defer func() {
					// if the "old" directory exists, we can remove it
					if _, err := os.Stat(oldName); err == nil {
						slog.Info("removing old directory", "directory", oldName)
						if err := os.RemoveAll(oldName); err != nil {
							fatalSetup("failed to remove old directory", "error", err, "directory", oldName)
						}
					}

					// once we're done, we can rename the already existing directory to something else,
					// so that we can rename our new directory to the correct name
					slog.Info("moving directory", "from", finalName, "to", oldName)
					if err := os.Rename(finalName, oldName); err != nil {
						fatalSetup("failed to rename directory", "error", err, "from", finalName, "to", oldName)
					}

					// and then we can rename our new directory to the correct name
					slog.Info("moving directory", "from", name, "to", finalName)
					if err := os.Rename(name, finalName); err != nil {
						fatalSetup("failed to rename directory", "error", err, "from", name, "to", finalName)
					}

					// and then we can remove the old directory
					slog.Info("removing old directory", "directory", oldName)
					if err := os.RemoveAll(oldName); err != nil {
						fatalSetup("failed to remove old directory", "error", err, "directory", oldName)
					}
				}()
			}

			slog.Info("writing to file", "name", name)

			db, err = mysql.NewLocalWriter(name)
			if err != nil {
				fatalSetup("failed to create local writer", "error", err, "name", name)
			}
		} else if destIsClipboard {
			clipboardBuf = new(bytes.Buffer)
			clipboardBuf.WriteString("set foreign_key_checks=0;\n\n")

			db, err = mysql.NewWriter(clipboardBuf)
			if err != nil {
				fatalSetup("failed to create writer", "error", err)
			}
		} else {
			// Anchor every dest pool conn to UTC, matching the source. Without
			// this a non-UTC dest session reinterprets the SHOW CREATE TABLE
			// output from the source, shifting boundary timestamp defaults past
			// the 32-bit seconds range and 1067'ing on CREATE.
			destDSN, err = ensureUTCSession(destDSN)
			if err != nil {
				fatalSetup("failed to apply UTC session tz to destination DSN", "error", err, "destinationDSN", friendlyName)
			}
			db, err = mysql.NewFromDSN(destDSN, destDSN)
			if err != nil {
				fatalSetup("failed to create destination connection", "error", err, "destinationDSN", destDSN)
			}
		}

		db.DisableUnusedColumnWarnings = true

		if *verbose {
			db.Log = func(detail mysql.LogDetail) {
				slog.Info(fmt.Sprintf("%s %s", red("dst:"), detail.Query))
			}
		}

		logFnDst := db.Log
		db.Log = func(detail mysql.LogDetail) {
			if logFnDst != nil {
				logFnDst(detail)
			}
		}

		dsts = append(dsts, destInfo{db, destIsPath, destIsClipboard, clipboardBuf})
	}

	// -diff / -missing / -drifted compare the source against a single database
	// destination.
	var diff *schemaDiff
	if diffMode || missingMode || driftedMode {
		if len(dsts) != 1 || dsts[0].isPath || dsts[0].isClipboard {
			fatalSetup("-diff, -missing, and -drifted require exactly one database destination")
		}
		if driftedMode && *insertIgnoreInto {
			fatalSetup("-drifted cannot be combined with -insert-ignore, which keeps the existing table definition")
		}
		setupStatus("comparing source and destination...")
		diff, err = computeSchemaDiff(src, dsts[0].db)
		if err != nil {
			fatalSetup("failed to compare source and destination", "error", err)
		}
		if diffMode {
			printDiffReport(destFriendlyNames[0], diff)
			os.Exit(0)
		}
	}

	var tableNames *[]string
	if missingMode || driftedMode {
		selected := diff.selectedTables(missingMode, driftedMode)
		tableNames = &selected
	} else {
		setupStatus("resolving tables...")
		tableNames, err = getTables(*aliasesFiles, *all, args, src)
		if err != nil {
			fatalSetup("failed to get tables", "error", err, "aliasesFile", *aliasesFiles, "all", *all, "args", *args)
		}
	}

	// get our tables ordered by the largest physical tables first
	// this *should* help performance, so that the longest table doesn't start last
	// and draw out the total process time
	// this also has the nice side effect of de-duplicating our tables list
	// we collect into a slice so it can be reused across multiple destinations
	var orderedTables []string
	if len(*tableNames) > 0 {
		setupStatus(fmt.Sprintf("ordering %d tables by size...", len(*tableNames)))
		tablesCh := make(chan string, len(*tableNames))
		go func() {
			defer close(tablesCh)
			err := src.Select(tablesCh, "select`table_name`"+
				"from`information_schema`.`TABLES`"+
				"where`table_schema`=database()"+
				"and`table_name`in({{ range $i, $table := .Tables }}{{ if $i }},{{ end }}{{ $table | printf `'%s'` }}{{ end }})"+
				"and`table_type`='BASE TABLE'"+
				"order by`data_length`+`index_length`desc", 0, mysql.Params{
				"Tables": *tableNames,
			})
			if err != nil {
				fatalSetup("failed to select tables", "error", err)
			}
		}()
		for t := range tablesCh {
			orderedTables = append(orderedTables, t)
		}
	}

	u.SetTables(orderedTables)

	// TUI mode replays the run header post-dismiss; non-TUI prints it now.
	if !useTUI {
		printRunHeader(sourceFriendly, destFriendlyNames, orderedTables)
	}

	var wg sync.WaitGroup

	slog.Info("swoof run started",
		"source", sourceFriendly,
		"destinations", destFriendlyNames,
		"tables", len(orderedTables),
		"threads", *threads)

	// FK constraints applied post-import so cross-references resolve.
	delayedFuncs := make(chan func() error, len(orderedTables))

	tableCount := 0
	for _, table := range orderedTables {
		tableCount++

		// this makes sure we capture tableName in a way that it doesn't
		// change on us within our loop
		// And IMO this is cleaner than having the func below accept the string
		tableName := table

		wg.Add(1)

		// Allocate the state even without the TUI so the finished-table log
		// reports the real row count instead of the nil receiver's 0 (#96).
		var state *tableState
		if u != nil {
			state = u.State(tableName)
		} else {
			state = &tableState{Name: tableName}
		}

		go func() {
			defer wg.Done()

			// Throttle after the bar is registered so progress rendering
			// reflects all tables from the start; the semaphore just paces
			// how many goroutines actually do work concurrently.
			guard <- struct{}{}
			defer func() { <-guard }()

			// compute the per-table destination, applying WriterWithSubdir for file dests
			tableDsts := make([]*mysql.Database, len(dsts))
			for i, d := range dsts {
				tableDsts[i] = d.db
				if d.isPath {
					tableDsts[i] = d.db.WriterWithSubdir(filepath.Join("tables", tableName))
				}
			}

			tempTableName := *tempTablePrefix + tableName
			tableStart := time.Now()

			// Safe to retry because the real table is only swapped in by the
			// delayed finalization pass, which runs after the attempt succeeds.
			runOnce := func(attempt int) (struct{}, error) {
				copyRows := !*skipData && !masks[tableName].noRows
				if attempt > 1 {
					slog.Warn("retrying table import",
						"tableName", tableName,
						"attempt", attempt)
					state.Reset()
				}
				state.Begin(attempt)

				// Fresh *sql.DB pool per attempt so NewFromDSN / Ping failures
				// also go through the retry loop, and each table goroutine's
				// cursors and metadata queries don't contend on a shared pool.
				srcTable, err := mysql.NewFromDSN(sourceDSN, sourceDSN)
				if err != nil {
					return struct{}{}, errors.Wrapf(err, "open source connection for %q", tableName)
				}
				defer func() {
					if err := srcTable.Close(); err != nil {
						slog.Warn("failed to close per-attempt source pool", "error", err, "tableName", tableName)
					}
				}()
				// Don't recycle connections mid-stream — cool-mysql's 27s default
				// is Lambda-oriented and wrong for multi-hour table imports.
				srcTable.SetMaxConnectionTime(0)
				srcTable.DisableUnusedColumnWarnings = true
				if src.Log != nil {
					srcTable.Log = src.Log
				}

				columns := make(chan struct {
					ColumnName           string `mysql:"COLUMN_NAME"`
					Position             int    `mysql:"ORDINAL_POSITION"`
					DataType             string `mysql:"DATA_TYPE"`
					ColumnType           string `mysql:"COLUMN_TYPE"`
					GenerationExpression string `mysql:"GENERATION_EXPRESSION"`
				})

				// Deliberately outside the errgroup below: errgroup cancels ctx
				// asynchronously after a goroutine returns an error, but the
				// metadata goroutine's defer close(columns) runs first, so the
				// drain loop could see a clean channel close and proceed into
				// destination DDL before the error surfaced.
				//
				// `GENERATION_EXPRESSION` sometimes exists and sometimes doesn't, so we can't select for it.
				// You MAY be able to check the `INFORMATION_SCHEMA` table for column info on `INFORMATION_SCHEMA` itself
				// but Aurora MySQL doesn't seem to have values for this, unlike regular MySQL.
				columnsErrCh := make(chan error, 1)
				go func() {
					defer close(columns)
					columnsErrCh <- srcTable.SelectContext(context.Background(), columns, "select*"+
						"from`INFORMATION_SCHEMA`.`columns`"+
						"where`TABLE_SCHEMA`=database()"+
						"and`table_name`='"+tableName+"'"+
						"order by`ORDINAL_POSITION`", 0)
				}()

				rowStruct := dynamicstruct.NewStruct()
				columnsQuotedBld := new(strings.Builder)
				i := 0
				masksApplied := 0

				// Drain columns into the dynamic row struct. Cool mysql channel
				// selecting keeps only one row in memory at a time.
				for c := range columns {
					if len(c.GenerationExpression) != 0 {
						// You can't insert into generated columns, and mysql will actually
						// throw errors if you try. Skip them entirely.
						continue
					}

					if i != 0 {
						columnsQuotedBld.WriteByte(',')
					}
					mask, masked := masks[tableName].columns[c.ColumnName]
					if masked {
						masksApplied++
						// In parentheses so the file's text can only be one expression. The
						// column's own name follows as the alias, which the struct tag and
						// the insert read.
						columnsQuotedBld.WriteByte('(')
						columnsQuotedBld.WriteString(mask)
						columnsQuotedBld.WriteByte(')')
					}
					columnsQuotedBld.WriteByte('`')
					columnsQuotedBld.WriteString(c.ColumnName)
					columnsQuotedBld.WriteByte('`')

					unsigned := strings.HasSuffix(c.ColumnType, "unsigned")

					f := "F" + strconv.Itoa(c.Position)
					tag := `mysql:"` + strings.ReplaceAll(c.ColumnName, `,`, `0x2C`) + `"`

					var v any

					// All field types are pointers so mysql scanning handles NULL gracefully.
					switch c.DataType {
					case "tinyint":
						if unsigned {
							v = new(uint8)
						} else {
							v = new(int8)
						}
					case "smallint":
						if unsigned {
							v = new(uint16)
						} else {
							v = new(int16)
						}
					case "int", "mediumint":
						if unsigned {
							v = new(uint32)
						} else {
							v = new(int32)
						}
					case "bigint":
						if unsigned {
							v = new(uint64)
						} else {
							v = new(int64)
						}
					case "float", "double":
						v = new(float64)
					case "decimal":
						if masked {
							// A mask expression can return any text, so its value is escaped as a string.
							v = new(string)
						} else {
							// mysql.Raw is passed directly into the query with no escaping;
							// safe here because a decimal from mysql can't contain breaking characters.
							v = new(mysql.Raw)
						}
					case "timestamp", "date", "datetime":
						v = new(string)
					case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob":
						v = new([]byte)
					case "char", "varchar", "text", "tinytext", "mediumtext", "longtext", "enum":
						v = new(string)
					case "json":
						// json.RawMessage lets cool mysql surround the value with charset info,
						// since mysql needs utf8 charset info for json columns.
						v = new(json.RawMessage)
					case "set":
						v = new(any)
					default:
						// Unknown column types are not transient — fail permanently so we
						// don't spin through retries on a schema shape we can't handle.
						// Drain remaining columns so the streaming goroutine can finish and
						// close its channel cleanly, then surface the error.
						for range columns {
						}
						<-columnsErrCh
						return struct{}{}, backoff.Permanent(errors.Errorf("unknown mysql column type %q for column %q on table %q", c.ColumnType, c.ColumnName, tableName))
					}

					rowStruct.AddField(f, v, tag)
					i++
				}

				// Collect the columns goroutine's result before any destination
				// DDL runs, so a failed column select never reaches it.
				if err := <-columnsErrCh; err != nil {
					return struct{}{}, errors.Wrapf(err, "select columns for %q", tableName)
				}

				// The columns were read again here, after the mask file was
				// checked. A mask whose column is gone would copy the real value
				// under the column's new name, so the table stops before any
				// destination DDL.
				if masksApplied != len(masks[tableName].columns) {
					return struct{}{}, backoff.Permanent(errors.Errorf("table %q now has %d of the %d columns the mask file names", tableName, masksApplied, len(masks[tableName].columns)))
				}

				structType := reflect.Indirect(reflect.ValueOf(rowStruct.Build().New())).Type()
				columnsQuoted := columnsQuotedBld.String()

				// errgroup scopes the row-stream, fan-out, and per-dest insert
				// goroutines for this attempt. First error cancels ctx so everyone
				// unwinds; g.Wait() returns the first error.
				g, ctx := errgroup.WithContext(context.Background())

				var count int64
				if copyRows && !*skipCount {
					countQ := "select count(*)`Count`from`" + tableName + "`"
					if *whereClause != "" {
						countQ += " where " + *whereClause + " "
					}
					if err := srcTable.SelectContext(ctx, &count, countQ, 0); err != nil {
						return struct{}{}, errors.Wrapf(masks.redact(err), "count rows for %q", tableName)
					}
					state.SetTotal(count)
				}

				// Build the finalization closure during the attempt but do NOT push it
				// to delayedFuncs until the attempt actually succeeds — otherwise a
				// failed+retried table would have two entries.
				var onSuccess func()

				if !*insertIgnoreInto {
					var tableInfo struct {
						CreateMySQL string `mysql:"Create Table"`
					}
					if err := srcTable.SelectContext(ctx, &tableInfo, "show create table`"+tableName+"`", 0); err != nil {
						return struct{}{}, errors.Wrapf(err, "show create table %q", tableName)
					}

					// FK constraints have globally unique names, so creating the temp table
					// with them inline would collide with the already-existing real table.
					// Strip them out here and re-apply after the rename.
					var constraints string

					constraintsStart := strings.Index(tableInfo.CreateMySQL, ",\n  CONSTRAINT ")
					if constraintsStart != -1 {
						// MySQL always gives constraints as a contiguous block, so locate
						// the last one and treat everything between as the constraint block.
						constraintsEnd := strings.LastIndex(tableInfo.CreateMySQL, ",\n  CONSTRAINT ")
						constraintsEnd = constraintsEnd + strings.IndexByte(tableInfo.CreateMySQL[constraintsEnd+2:], '\n') + 2
						constraints = tableInfo.CreateMySQL[constraintsStart:constraintsEnd]
						tableInfo.CreateMySQL = tableInfo.CreateMySQL[:constraintsStart] + tableInfo.CreateMySQL[constraintsEnd:]
					}

					createSuffix := strings.TrimPrefix(tableInfo.CreateMySQL, "CREATE TABLE `"+tableName+"`")

					for _, dst := range tableDsts {
						if !*dryRun {
							if err := dst.Exec("drop table if exists`" + tempTableName + "`"); err != nil {
								return struct{}{}, errors.Wrapf(err, "drop temp table %q", tempTableName)
							}
							if err := dst.Exec("CREATE TABLE `" + tempTableName + "`" + createSuffix); err != nil {
								return struct{}{}, errors.Wrapf(err, "create temp table %q", tempTableName)
							}
						}
					}

					onSuccess = func() {
						// Queued to run after all tables finish importing. Renames the temp
						// table over the real one, re-adds constraints, and copies triggers.
						delayedFuncs <- func() error {
							finalizeStart := time.Now()
							if !*dryRun {
								for _, dst := range tableDsts {
									if err := dst.Exec("drop table if exists`" + tableName + "`"); err != nil {
										return errors.Wrapf(err, "drop table %q", tempTableName)
									}

									// Non-atomic rename on purpose — atomic would also rename
									// other tables' FK references to point at the old name.
									// Small downtime on live dest is the accepted tradeoff.
									if err := dst.Exec("alter table`" + tempTableName + "`rename`" + tableName + "`"); err != nil {
										return errors.Wrapf(err, "rename table %q to %q", tempTableName, tableName)
									}

									if len(constraints) != 0 {
										if err := dst.Exec("alter table`" + tableName + "`" + strings.ReplaceAll(strings.TrimLeft(constraints, ","), "\n", "\nadd")); err != nil {
											slog.Warn("failed to add constraints to table", "error", err, "tableName", tableName)
										}
									}
								}
							}

							// Triggers: copy from the source (top-level src, since per-table
							// pool is already closed by the time delayed funcs run) to every dest.
							triggers := make(chan struct {
								Trigger string
							})
							var triggerSelectErr error
							go func() {
								defer close(triggers)
								if err := src.Select(triggers, "show triggers where`table`='"+tableName+"'", 0); err != nil {
									triggerSelectErr = err
								}
							}()
							for r := range triggers {
								var trigger struct {
									CreateMySQL string `mysql:"SQL Original Statement"`
								}
								if err := src.Select(&trigger, "show create trigger`"+r.Trigger+"`", 0); err != nil {
									return errors.Wrapf(err, "select trigger creation syntax for %q on table %q", r.Trigger, tableName)
								}

								// Strip DEFINER — the definer user may not exist on dest.
								trigger.CreateMySQL = definerRegexp.ReplaceAllString(trigger.CreateMySQL, "")

								if !*dryRun {
									for _, dst := range tableDsts {
										if err := dst.Exec(trigger.CreateMySQL); err != nil {
											return errors.Wrapf(err, "execute trigger creation SQL for %q on table %q", r.Trigger, tableName)
										}
									}
								}
							}
							if triggerSelectErr != nil {
								return errors.Wrapf(triggerSelectErr, "select triggers for table %q", tableName)
							}
							state.Finalize()
							slog.Info("finalized table",
								"tableName", tableName,
								"duration", time.Since(finalizeStart).Round(time.Millisecond))
							return nil
						}
					}
				}

				if attempt == 1 {
					if count > 0 {
						slog.Info("starting table", "tableName", tableName, "rows", count)
					} else {
						slog.Info("starting table", "tableName", tableName)
					}
				}

				if copyRows && !*dryRun {
					insertPrefix := "insert into`" + tempTableName + "`"
					if *insertIgnoreInto {
						insertPrefix = "insert ignore into`" + tableName + "`"
					}

					// Spawned only after every synchronous setup step succeeds — a
					// pre-insert failure would otherwise return without g.Wait(),
					// leaking this producer blocked on a buffer with no consumer
					// and holding a source connection across the retry.
					srcChRef := reflect.MakeChan(reflect.ChanOf(reflect.BothDir, structType), *rowBufferSize)

					g.Go(func() error {
						defer srcChRef.Close()

						q := "select /*+ MAX_EXECUTION_TIME(2147483647) */ " + columnsQuoted + "from`" + tableName + "`"
						if *whereClause != "" {
							q += " where " + *whereClause + " "
						}
						if err := srcTable.SelectContext(ctx, srcChRef.Interface(), q, 0); err != nil {
							return errors.Wrapf(masks.redact(err), "select rows for %q", tableName)
						}
						return nil
					})

					if len(dsts) == 1 {
						// Single destination: consume source channel directly.
						g.Go(func() error {
							inserter := tableDsts[0].I().SetAfterRowExec(func(_ time.Time) {
								state.Increment()
							})
							if err := inserter.InsertContext(ctx, insertPrefix, srcChRef.Interface()); err != nil {
								return errors.Wrapf(err, "insert into %q", tableName)
							}
							return nil
						})
					} else {
						// Multiple destinations: fan out each row from the single source
						// channel to per-dest channels so the source is read only once.
						dstChRefs := make([]reflect.Value, len(dsts))
						for j := range dsts {
							dstChRefs[j] = reflect.MakeChan(reflect.ChanOf(reflect.BothDir, structType), *rowBufferSize)
						}

						g.Go(func() error {
							defer func() {
								for _, ref := range dstChRefs {
									ref.Close()
								}
							}()
							doneRef := reflect.ValueOf(ctx.Done())
							// Pre-allocated reflect.SelectCase slices — reused every
							// iteration. Allocating fresh per-row would burn millions
							// of tiny allocations on a big multi-dest fan-out.
							recvCases := []reflect.SelectCase{
								{Dir: reflect.SelectRecv, Chan: srcChRef},
								{Dir: reflect.SelectRecv, Chan: doneRef},
							}
							sendCasesByDest := make([][]reflect.SelectCase, len(dstChRefs))
							for i, ref := range dstChRefs {
								sendCasesByDest[i] = []reflect.SelectCase{
									{Dir: reflect.SelectSend, Chan: ref},
									{Dir: reflect.SelectRecv, Chan: doneRef},
								}
							}
							for {
								chosen, val, ok := reflect.Select(recvCases)
								if chosen == 1 {
									return ctx.Err()
								}
								if !ok {
									return nil
								}
								// Send to each dest channel with ctx cancellation awareness —
								// otherwise a downed insert goroutine that stopped receiving
								// would deadlock the fan-out.
								for i := range dstChRefs {
									sendCasesByDest[i][0].Send = val
									if chosen, _, _ := reflect.Select(sendCasesByDest[i]); chosen == 1 {
										return ctx.Err()
									}
								}
							}
						})

						for j := range dsts {
							g.Go(func() error {
								inserter := tableDsts[j].I()
								// Track progress from the first destination only.
								if j == 0 {
									inserter = inserter.SetAfterRowExec(func(_ time.Time) {
										state.Increment()
									})
								}
								if err := inserter.InsertContext(ctx, insertPrefix, dstChRefs[j].Interface()); err != nil {
									return errors.Wrapf(err, "insert into %q (dest %d)", tableName, j)
								}
								return nil
							})
						}
					}
				}

				if err := g.Wait(); err != nil {
					return struct{}{}, err
				}

				// All streams and inserts succeeded — queue the finalization closure.
				if onSuccess != nil {
					onSuccess()
				}

				return struct{}{}, nil
			}

			bop := backoff.NewExponentialBackOff()
			bop.InitialInterval = 1 * time.Second
			bop.MaxInterval = 30 * time.Second

			attempts := 0
			wrappedOp := func() (struct{}, error) {
				attempts++
				v, err := runOnce(attempts)
				if err == nil {
					return v, nil
				}
				var perm *backoff.PermanentError
				if stderrors.As(err, &perm) {
					return v, err
				}
				// -insert-ignore writes directly to the real table (no temp swap),
				// so retry after a partial first attempt would double-insert rows
				// on tables without a unique key.
				if *insertIgnoreInto {
					return v, backoff.Permanent(err)
				}
				if !isTransientError(err) {
					return v, backoff.Permanent(err)
				}
				short := rootErrorMsg(err)
				slog.Warn("transient table import error, will retry",
					"tableName", tableName,
					"attempt", attempts,
					"cause", short,
					"error", err,
					"chain", formatErrorChain(err),
					"stack", extractErrorStack(err))
				state.Retrying(short)
				return v, err
			}

			if _, err := backoff.Retry(context.Background(), wrappedOp,
				backoff.WithBackOff(bop),
				backoff.WithMaxTries(5),
				// Disable backoff's default 15-minute total-time budget — a
				// multi-hour table attempt would exceed it on the first try
				// and skip retry entirely. MaxTries above bounds attempts.
				backoff.WithMaxElapsedTime(0),
			); err != nil {
				inner := err
				var perm *backoff.PermanentError
				if stderrors.As(err, &perm) {
					inner = perm.Err
				}
				slog.Error("table import failed after retries",
					"error", inner,
					"chain", formatErrorChain(inner),
					"stack", extractErrorStack(inner),
					"tableName", tableName,
					"attempts", attempts)
				state.Fail(rootErrorMsg(inner))
				if u != nil {
					u.Fatal(fmt.Errorf("table %q import failed after %d attempts: %w", tableName, attempts, inner))
					return
				}
				os.Exit(1)
			}

			elapsed := time.Since(tableStart).Round(time.Second)
			if attempts > 1 {
				slog.Info("recovered after retries",
					"tableName", tableName,
					"attempts", attempts,
					"duration", elapsed)
			}
			slog.Info("finished table",
				"tableName", tableName,
				"rows", state.Rows(),
				"duration", elapsed)

			state.Complete()
			// -insert-ignore has no delayed swap, so finalize TUI state now.
			if *insertIgnoreInto {
				state.Finalize()
			}
		}()
	}

	workersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersDone)
	}()

	if u != nil {
		// If the TUI exits before workers finish, either the user interrupted
		// (Ctrl+C / q -> errInterrupted) or a worker hit a permanent failure
		// and called u.Fatal. We can't gracefully cancel the in-flight workers
		// (no shared ctx), so force-exit either way; differentiate the message
		// and exit code based on the recorded firstErr.
		select {
		case <-workersDone:
		case <-u.Done():
			log.SetOutput(os.Stderr)
			fatalErr := u.FirstError()
			path := u.LogPath()
			if stderrors.Is(fatalErr, errInterrupted) {
				fmt.Fprintln(os.Stderr, "\nswoof: interrupted")
				if path != "" {
					fmt.Fprintf(os.Stderr, "log: %s\n", path)
				}
				os.Exit(130)
			}
			if fatalErr != nil {
				fmt.Fprintf(os.Stderr, "\nswoof: %v\n", fatalErr)
			}
			if path != "" {
				fmt.Fprintf(os.Stderr, "full log: %s\n", path)
			}
			os.Exit(1)
		}

		if fatalErr := u.FirstError(); fatalErr != nil {
			u.Stop()
			log.SetOutput(os.Stderr)
			fmt.Fprintf(os.Stderr, "\nswoof: %v\n", fatalErr)
			if path := u.LogPath(); path != "" {
				fmt.Fprintf(os.Stderr, "full log: %s\n", path)
			}
			os.Exit(1)
		}

		slog.Info("table imports complete",
			"tables", tableCount,
			"duration", time.Since(start).Round(time.Second))
	} else {
		<-workersDone
	}

	// Finalize keeps the TUI alive so swap progress shows in the log pane.
	finalizeErr := func() error {
		if !*insertIgnoreInto {
			close(delayedFuncs)

			slog.Info("finalizing table imports...")

			for f := range delayedFuncs {
				if err := f(); err != nil {
					return err
				}
			}
		}

		// funcs, views, and procs are read from source once and applied to all dests
		if *funcs {
			slog.Info("importing functions...")

			funcDsts := make([]*mysql.Database, len(dsts))
			for i, d := range dsts {
				funcDsts[i] = d.db
				if d.isPath {
					funcDsts[i] = d.db.WriterWithSubdir("funcs")
				}
			}

			var srcFuncs []struct {
				FuncName string `mysql:"ROUTINE_NAME"`
			}
			if err := src.Select(&srcFuncs, "select`ROUTINE_NAME`"+
				"from`information_schema`.`ROUTINES`"+
				"where`ROUTINE_SCHEMA`=database()"+
				"and`ROUTINE_TYPE`='FUNCTION'", 0); err != nil {
				return errors.Wrap(err, "select functions")
			}

			if missingMode {
				keep := sliceToSet(diff.Missing.Funcs)
				filtered := srcFuncs[:0]
				for _, f := range srcFuncs {
					if keep[f.FuncName] {
						filtered = append(filtered, f)
					}
				}
				srcFuncs = filtered
			}

			for _, f := range srcFuncs {
				var funcInfo struct {
					CreateMySQL string `mysql:"Create Function"`
				}
				if err := src.Select(&funcInfo, "show create function`"+f.FuncName+"`", 0); err != nil {
					return errors.Wrapf(err, "select function creation syntax for %q", f.FuncName)
				}

				funcInfo.CreateMySQL = definerRegexp.ReplaceAllString(funcInfo.CreateMySQL, "")

				if !*dryRun {
					for _, dst := range funcDsts {
						if err := dst.Exec("drop function if exists`" + f.FuncName + "`"); err != nil {
							return errors.Wrapf(err, "drop function %q", f.FuncName)
						}
						if err := dst.Exec(funcInfo.CreateMySQL); err != nil {
							return errors.Wrapf(err, "create function %q", f.FuncName)
						}
					}
				}
			}
		}

		if *views {
			slog.Info("importing views...")

			viewDsts := make([]*mysql.Database, len(dsts))
			for i, d := range dsts {
				viewDsts[i] = d.db
				if d.isPath {
					viewDsts[i] = d.db.WriterWithSubdir("views")
				}
			}

			var srcViews []struct {
				ViewName string `mysql:"TABLE_NAME"`
			}
			if err := src.Select(&srcViews, "select`TABLE_NAME`"+
				"from`information_schema`.`TABLES`"+
				"where`TABLE_SCHEMA`=database()"+
				"and`TABLE_TYPE`='VIEW'", 0); err != nil {
				return errors.Wrap(err, "select views")
			}

			if missingMode {
				keep := sliceToSet(diff.Missing.Views)
				filtered := srcViews[:0]
				for _, v := range srcViews {
					if keep[v.ViewName] {
						filtered = append(filtered, v)
					}
				}
				srcViews = filtered
			}

			for _, v := range srcViews {
				var view struct {
					CreateMySQL string `mysql:"Create View"`
				}
				if err := src.Select(&view, "show create view`"+v.ViewName+"`", 0); err != nil {
					return errors.Wrapf(err, "select view creation syntax for %q", v.ViewName)
				}

				view.CreateMySQL = definerRegexp.ReplaceAllString(view.CreateMySQL, "")

				if !*dryRun {
					for _, dst := range viewDsts {
						if err := dst.Exec("drop view if exists`" + v.ViewName + "`"); err != nil {
							return errors.Wrapf(err, "drop view %q", v.ViewName)
						}
						if err := dst.Exec(view.CreateMySQL); err != nil {
							return errors.Wrapf(err, "create view %q", v.ViewName)
						}
					}
				}
			}
		}

		if *procs {
			slog.Info("importing stored procedures...")

			procDsts := make([]*mysql.Database, len(dsts))
			for i, d := range dsts {
				procDsts[i] = d.db
				if d.isPath {
					procDsts[i] = d.db.WriterWithSubdir("procs")
				}
			}

			var srcProcs []struct {
				ProcName string `mysql:"ROUTINE_NAME"`
			}
			if err := src.Select(&srcProcs, "select`ROUTINE_NAME`"+
				"from`information_schema`.`ROUTINES`"+
				"where`ROUTINE_SCHEMA`=database()"+
				"and`ROUTINE_TYPE`='PROCEDURE'", 0); err != nil {
				return errors.Wrap(err, "select stored procedures")
			}

			if missingMode {
				keep := sliceToSet(diff.Missing.Procs)
				filtered := srcProcs[:0]
				for _, p := range srcProcs {
					if keep[p.ProcName] {
						filtered = append(filtered, p)
					}
				}
				srcProcs = filtered
			}

			for _, p := range srcProcs {
				var procInfo struct {
					CreateMySQL string `mysql:"Create Procedure"`
				}
				if err := src.Select(&procInfo, "show create procedure`"+p.ProcName+"`", 0); err != nil {
					return errors.Wrapf(err, "select stored procedure creation syntax for %q", p.ProcName)
				}

				procInfo.CreateMySQL = definerRegexp.ReplaceAllString(procInfo.CreateMySQL, "")

				if !*dryRun {
					for _, dst := range procDsts {
						if err := dst.Exec("drop procedure if exists`" + p.ProcName + "`"); err != nil {
							return errors.Wrapf(err, "drop stored procedure %q", p.ProcName)
						}
						if err := dst.Exec(procInfo.CreateMySQL); err != nil {
							return errors.Wrapf(err, "create stored procedure %q", p.ProcName)
						}
					}
				}
			}
		}

		for _, d := range dsts {
			if d.isClipboard {
				d.clipboard.WriteString("set foreign_key_checks=1;\n")

				if err := clipboard.Init(); err != nil {
					return errors.Wrap(err, "initialize clipboard")
				}

				if _, err := clipboard.Write(context.Background(), clipboard.FmtText, d.clipboard.Bytes()); err != nil {
					return errors.Wrap(err, "write clipboard")
				}

				slog.Info("copied to clipboard", "size", len(d.clipboard.Bytes()))
			}
		}

		return nil
	}()

	if finalizeErr != nil {
		if u != nil {
			u.Fatal(finalizeErr)
			<-u.Done()
			log.SetOutput(os.Stderr)
			fmt.Fprintf(os.Stderr, "\nswoof: %v\n", finalizeErr)
			if path := u.LogPath(); path != "" {
				fmt.Fprintf(os.Stderr, "full log: %s\n", path)
			}
		} else {
			slog.Error("finalization failed", "error", finalizeErr)
		}
		os.Exit(1)
	}

	// Ctrl+C / q during finalize: skip the success banner. Can't abort
	// finalize itself — partial swap would leave dest in a worse state.
	if u != nil && stderrors.Is(u.FirstError(), errInterrupted) {
		log.SetOutput(os.Stderr)
		fmt.Fprintln(os.Stderr, "\nswoof: interrupted")
		if path := u.LogPath(); path != "" {
			fmt.Fprintf(os.Stderr, "log: %s\n", path)
		}
		os.Exit(130)
	}

	slog.Info("finished importing tables", "count", tableCount, "destinations", len(dsts), "duration", time.Since(start))

	notifyDesktop("Swoof complete!", fmt.Sprintf("Swoofed %d tables in %s",
		tableCount, time.Since(start).Round(time.Second)))

	if u != nil {
		u.MarkCompleted()
		<-u.Done()
		log.SetOutput(os.Stderr)

		// Replay setup + run summary into scrollback now that alt-screen is gone.
		fmt.Fprintln(os.Stderr)
		for _, msg := range setupStatuses {
			printSetupStatus(msg)
		}
		fmt.Fprintln(os.Stderr)
		if len(orderedTables) > 0 {
			printTableColumns(orderedTables)
			fmt.Fprintln(os.Stderr)
		}
		printRunSummaryLabels(sourceFriendly, destFriendlyNames, orderedTables)
		fmt.Fprintln(os.Stderr)
		if path := u.LogPath(); path != "" {
			fmt.Fprintf(os.Stderr, "log: %s\n", path)
		}
	}
}
