package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"sharedir/internal/app"
	"sharedir/internal/i18n"
)

type commandDiagnostic struct {
	Code    string
	Message string
}

func (e *commandDiagnostic) Error() string { return e.Code + ": " + e.Message }

func commandError(code, message string) error {
	return &commandDiagnostic{Code: code, Message: message}
}

func commandFlagSet(name, helpKey string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() { fmt.Fprintln(os.Stdout, i18n.T(helpKey)) }
	return fs
}

func parseCommandFlags(fs *flag.FlagSet, args []string, errorCode string) (bool, error) {
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return true, nil
	}
	if err != nil || fs.NArg() != 0 {
		return false, commandError(errorCode, i18n.T("Invalid command flags."))
	}
	return false, nil
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func commandErrorFromControl(err error) error {
	if err == nil {
		return nil
	}
	var controlErr *app.ControlError
	if errors.As(err, &controlErr) {
		code := controlErr.Code
		if !validDiagnosticCode(code) {
			code = "control_error"
		}
		return commandError(code, i18n.T(code))
	}
	if errors.Is(err, app.ErrNotRunning) {
		return commandError("control_not_running", i18n.T("daemon is not running"))
	}
	if errors.Is(err, app.ErrUnresponsive) {
		return commandError("control_unresponsive", i18n.T("daemon is not responding"))
	}
	return commandError("control_error", i18n.T("Control request failed."))
}

func validDiagnosticCode(code string) bool {
	if code == "" || len(code) > 64 {
		return false
	}
	for _, r := range code {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_') {
			return false
		}
	}
	return true
}

func cmdHistory(home string, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(os.Stdout, i18n.T(i18n.HistoryHelp))
		return nil
	}
	switch args[0] {
	case "list":
		return cmdHistoryList(home, args[1:])
	case "restore":
		return cmdHistoryRestore(home, args[1:])
	case "delete":
		return cmdHistoryDelete(home, args[1:])
	default:
		return commandError("history_invalid", i18n.T("Unknown history action."))
	}
}

func cmdHistoryList(home string, args []string) error {
	fs := commandFlagSet("history list", i18n.HistoryHelp)
	var generation uint64
	limit := fs.Int("limit", 50, "")
	cursor := fs.String("cursor", "", "")
	name := fs.String("name", "", "")
	asJSON := fs.Bool("json", false, "")
	fs.Uint64Var(&generation, "generation", 0, "")
	help, err := parseCommandFlags(fs, args, "history_invalid")
	if err != nil || help {
		return err
	}
	if !flagWasSet(fs, "generation") {
		return commandError("history_invalid", i18n.T("History generation is required, including generation zero."))
	}
	if *limit < 1 || *limit > 50 || !validCLIHistoryCursor(*cursor) || (*name != "" && !validCLIHistoryName(*name)) {
		return commandError("history_invalid", i18n.T("Invalid history list query."))
	}
	ctl := app.NewCtl(home)
	page, err := ctl.HistoryList(app.HistoryListRequest{Generation: generation, Limit: *limit, Cursor: *cursor, Name: *name})
	if err != nil {
		return commandErrorFromControl(err)
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(page)
	}
	fmt.Println(i18n.T("History generation %d: %d entries", page.Generation, len(page.Entries)))
	if len(page.Entries) == 0 {
		fmt.Println("  " + i18n.T("No history entries."))
	}
	for _, entry := range page.Entries {
		details := ""
		if entry.Protected {
			details += ", " + i18n.T("protected")
		}
		if entry.HasSnapshot {
			details += ", " + i18n.T("original and snapshot available")
		} else if entry.Changed {
			details += ", " + i18n.T("original only; no pre-change snapshot")
		}
		fmt.Printf("  %s  %-8s %8d B  %s  %s%s\n", entry.ID, i18n.T(entry.Event), entry.Size, entry.CreatedAt, strconv.Quote(entry.Name), details)
	}
	if page.NextCursor != "" {
		fmt.Println(i18n.T("More entries; continue with --cursor %s", page.NextCursor))
	}
	return nil
}

func cmdHistoryRestore(home string, args []string) error {
	fs := commandFlagSet("history restore", i18n.HistoryHelp)
	var generation uint64
	id := fs.String("id", "", "")
	variant := fs.String("variant", "", "")
	asJSON := fs.Bool("json", false, "")
	fs.Uint64Var(&generation, "generation", 0, "")
	help, err := parseCommandFlags(fs, args, "history_invalid")
	if err != nil || help {
		return err
	}
	if !flagWasSet(fs, "generation") {
		return commandError("history_invalid", i18n.T("History generation is required, including generation zero."))
	}
	if !validCLIHistoryID(*id) || (*variant != "original" && *variant != "snapshot") {
		return commandError("history_invalid", i18n.T("Restore requires a canonical ID and --variant original|snapshot."))
	}
	ctl := app.NewCtl(home)
	result, err := ctl.HistoryRestore(app.HistoryRestoreRequest{Generation: generation, ID: *id, Variant: *variant})
	if err != nil {
		return commandErrorFromControl(err)
	}
	refreshHistoryViews(ctl, generation)
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	fmt.Println(i18n.T("Restored as %s; it is a new synchronized file.", strconv.Quote(result.Name)))
	return nil
}

func cmdHistoryDelete(home string, args []string) error {
	fs := commandFlagSet("history delete", i18n.HistoryHelp)
	var generation uint64
	id := fs.String("id", "", "")
	confirm := fs.Bool("confirm", false, "")
	asJSON := fs.Bool("json", false, "")
	fs.Uint64Var(&generation, "generation", 0, "")
	help, err := parseCommandFlags(fs, args, "history_invalid")
	if err != nil || help {
		return err
	}
	if !flagWasSet(fs, "generation") {
		return commandError("history_invalid", i18n.T("History generation is required, including generation zero."))
	}
	if !validCLIHistoryID(*id) {
		return commandError("history_invalid", i18n.T("Delete requires a canonical history ID."))
	}
	if !*confirm || !flagWasSet(fs, "confirm") {
		return commandError("history_invalid", i18n.T("Deletion requires explicit --confirm after reviewing the entry, both versions, and late-write risk."))
	}
	ctl := app.NewCtl(home)
	result, err := ctl.HistoryDelete(app.HistoryDeleteRequest{Generation: generation, ID: *id, Confirm: true})
	if err != nil {
		return commandErrorFromControl(err)
	}
	refreshHistoryViews(ctl, generation)
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	fmt.Println(i18n.T("Deleted both retained versions for %s; an open descriptor can still write late changes.", *id))
	return nil
}

func refreshHistoryViews(ctl *app.Ctl, generation uint64) {
	_, _ = ctl.HistoryList(app.HistoryListRequest{Generation: generation, Limit: 1})
	_, _ = ctl.Status()
}
func printHistoryStatus(status *app.HistoryStatus) {
	if status == nil {
		return
	}
	if status.Versions < 0 || status.LogicalBytes < 0 || status.LimitBytes < 0 || status.FreeBytes < 0 || status.ReserveBytes < 0 {
		fmt.Println(i18n.T("History status is unavailable or invalid."))
		return
	}
	fmt.Println()
	if status.ReasonCode == "history_unavailable" {
		fmt.Println(i18n.T("History usage is unavailable (generation %d).", status.Generation))
		if status.Reason != "" {
			fmt.Println(i18n.T("History observation unavailable: %s", strconv.Quote(status.Reason)))
		}
		return
	}
	fmt.Println(i18n.T("History: %d versions, %s used of %s; %s free, %s reserved (generation %d).",
		status.Versions, formatHistoryBytes(status.LogicalBytes), formatHistoryBytes(status.LimitBytes),
		formatHistoryBytes(status.FreeBytes), formatHistoryBytes(status.ReserveBytes), status.Generation))
	if status.Blocked {
		fmt.Println(i18n.T("History is blocked (%s): %s", i18n.T(status.ReasonCode), strconv.Quote(status.Reason)))
	}
}

func formatHistoryBytes(value int64) string {
	const unit = int64(1 << 20)
	if value < unit {
		return i18n.T("%d bytes", value)
	}
	return i18n.T("%.1f MiB", float64(value)/float64(unit))
}

func validCLIHistoryID(id string) bool {
	if len(id) != 32 || strings.ToLower(id) != id {
		return false
	}
	for _, r := range id {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

func validCLIHistoryCursor(cursor string) bool {
	if len(cursor) > 2048 {
		return false
	}
	for _, r := range cursor {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("-._~", r)) {
			return false
		}
	}
	return true
}

func validCLIHistoryName(name string) bool {
	return utf8.ValidString(name) && name != "" && name != "." && !path.IsAbs(name) && path.Clean(name) == name &&
		!strings.ContainsAny(name, "\\\x00") && name != ".." && !strings.HasPrefix(name, "../") && norm.NFC.IsNormalString(name)
}
