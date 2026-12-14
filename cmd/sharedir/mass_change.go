package main

import (
	"context"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sharedir/internal/app"
	"sharedir/internal/folder"
	"sharedir/internal/i18n"
)

const massDecisionPollInterval = 250 * time.Millisecond

func cmdMassChange(home string, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(os.Stdout, i18n.T(i18n.MassChangeHelp))
		return nil
	}
	action := args[0]
	if action != "approve" && action != "decline" {
		return commandError("mass_change_invalid", i18n.T("Unknown mass-change action."))
	}
	fs := commandFlagSet("mass-change "+action, i18n.MassChangeHelp)
	direction := fs.String("direction", "", "")
	peer := fs.String("peer", "", "")
	token := fs.String("token", "", "")
	wait := fs.Duration("wait", 300*time.Second, "")
	asJSON := fs.Bool("json", false, "")
	help, err := parseCommandFlags(fs, args[1:], "mass_change_invalid")
	if err != nil || help {
		return err
	}
	if *direction != "outbound" && *direction != "inbound" || *wait < 0 {
		return commandError("mass_change_invalid", i18n.T("Invalid direction or wait duration."))
	}
	if *direction == "inbound" && !validCLIMassPeerID(*peer) || *direction == "outbound" && *peer != "" {
		return commandError("mass_change_invalid", i18n.T("Peer identity must match the decision direction."))
	}
	if !validCLIMassToken(*token) {
		return commandError("mass_change_invalid", i18n.T("A valid decision token is required."))
	}
	decision := action
	request := app.MassChangeDecisionRequest{Direction: *direction, PeerID: *peer, Decision: decision, Token: *token}
	ctl := app.NewCtl(home)
	status, err := ctl.Status()
	if err != nil {
		return commandErrorFromControl(err)
	}
	if !matchesDisplayedMassDecision(status.MassChange, request) {
		return commandError("mass_change_stale", i18n.T("Candidate changed; refresh status and review the current decision."))
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	deadline := time.Now().Add(*wait)
	accepted, err := ctl.RequestMassChange(ctx, request)
	if err != nil {
		return commandErrorFromControl(err)
	}
	if *wait == 0 {
		printMassDecisionPending(accepted.RequestID, *asJSON)
		return commandError("mass_change_pending", i18n.T("Decision request %s is still pending; it is not approved or declined.", accepted.RequestID))
	}

	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			printMassDecisionPending(accepted.RequestID, *asJSON)
			return commandError("mass_change_pending", i18n.T("Decision request %s is still pending; it is not approved or declined.", accepted.RequestID))
		}
		result, pollErr := ctl.MassChangeDecision(ctx, accepted.RequestID, remaining)
		if pollErr != nil {
			if errors.Is(pollErr, context.Canceled) || ctx.Err() != nil || time.Until(deadline) <= 0 {
				printMassDecisionPending(accepted.RequestID, *asJSON)
				return commandError("mass_change_pending", i18n.T("Decision request %s is still pending; it is not approved or declined.", accepted.RequestID))
			}
			return commandErrorFromControl(pollErr)
		}
		if result.State != "pending" {
			if result.State == "approved" && decision == "approve" || result.State == "declined" && decision == "decline" {
				if result.ErrorCode != "" {
					printMassDecisionResult(*result, *asJSON)
					return commandError("control_invalid_response", i18n.T("The terminal decision included an error code."))
				}
				printMassDecisionResult(*result, *asJSON)
				return nil
			}
			code := massDecisionFailureCode(result, decision)
			printMassDecisionResult(*result, *asJSON)
			return commandError(code, i18n.T(code))
		}
		if result.ErrorCode != "" {
			printMassDecisionResult(*result, *asJSON)
			code := safeMassErrorCode(result.ErrorCode)
			return commandError(code, i18n.T(code))
		}
		timer := time.NewTimer(min(massDecisionPollInterval, time.Until(deadline)))
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			printMassDecisionPending(accepted.RequestID, *asJSON)
			return commandError("mass_change_pending", i18n.T("Decision request %s is still pending; it is not approved or declined.", accepted.RequestID))
		case <-timer.C:
		}
	}
}

func matchesDisplayedMassDecision(status *folder.MassChangeStatus, request app.MassChangeDecisionRequest) bool {
	return status != nil && status.State == "awaiting_decision" && status.Token != "" &&
		status.Token == request.Token && status.Direction == request.Direction && status.PeerID == request.PeerID
}

func printMassDecisionPending(requestID string, asJSON bool) {
	printMassDecisionResult(app.MassChangeDecisionStatus{RequestID: requestID, State: "pending"}, asJSON)
}

func printMassDecisionResult(result app.MassChangeDecisionStatus, asJSON bool) {
	if asJSON {
		_ = json.NewEncoder(os.Stdout).Encode(result)
		return
	}
	if result.State == "pending" {
		fmt.Println(i18n.T("Decision request %s is still pending; it is not approved or declined.", result.RequestID))
		return
	}
	fmt.Println(i18n.T("Decision request %s: %s", result.RequestID, i18n.T(result.State)))
}

func massDecisionFailureCode(result *app.MassChangeDecisionStatus, requestedDecision string) string {
	if result.ErrorCode != "" {
		return safeMassErrorCode(result.ErrorCode)
	}
	switch result.State {
	case "stale":
		return "mass_change_stale"
	case "blocked":
		return "mass_change_blocked"
	case "declined":
		if requestedDecision == "approve" {
			return "mass_change_declined"
		}
		return "mass_change_conflict"
	case "approved":
		return "mass_change_conflict"
	default:
		return "control_invalid_response"
	}
}

func safeMassErrorCode(code string) string {
	if validDiagnosticCode(code) {
		return code
	}
	return "control_invalid_response"
}

func validCLIMassPeerID(peer string) bool {
	if len(peer) != 52 {
		return false
	}
	encoding := base32.StdEncoding.WithPadding(base32.NoPadding)
	decoded, err := encoding.DecodeString(peer)
	return err == nil && len(decoded) == 32 && encoding.EncodeToString(decoded) == peer
}

func validCLIMassToken(token string) bool {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) || strings.ContainsRune(token, '=') {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	return err == nil && len(decoded) == 32 && base64.RawURLEncoding.EncodeToString(decoded) == token
}

func printMassChangeStatus(status *folder.MassChangeStatus) {
	if status == nil {
		return
	}
	peer := i18n.T("local device")
	if status.PeerID != "" {
		peer = strconvQuote(status.PeerName)
		if status.PeerName == "" {
			peer = strconvQuote(status.PeerID)
		}
	}
	fmt.Println()
	fmt.Println(i18n.T("Mass-change decision (%s) for %s", i18n.T(status.Direction), peer))
	fmt.Println(i18n.T("State: %s", i18n.T(status.State)))
	fmt.Println(i18n.T("Changes: %d deletes, %d replacements of %d existing files", status.DeleteCount, status.ReplaceCount, status.BaselineFiles))
	fmt.Println(i18n.T("Reason: %s", strconvQuote(status.Reason)))
	printMassExamples(i18n.T("Delete examples:"), status.DeleteExamples)
	printMassExamples(i18n.T("Replacement examples:"), status.ReplaceExamples)
	if status.State != "awaiting_decision" || !validCLIMassToken(status.Token) || (status.Direction != "inbound" && status.Direction != "outbound") {
		return
	}
	fmt.Println(i18n.T("Decision token: %s", status.Token))
	approve := fmt.Sprintf("sharedir mass-change approve --direction %s", status.Direction)
	decline := fmt.Sprintf("sharedir mass-change decline --direction %s", status.Direction)
	if status.Direction == "inbound" && validCLIMassPeerID(status.PeerID) {
		approve += " --peer " + status.PeerID
		decline += " --peer " + status.PeerID
	}
	fmt.Println(i18n.T("Approve command: %s --token %s", approve, status.Token))
	fmt.Println(i18n.T("Decline command: %s --token %s", decline, status.Token))
}

func printMassExamples(label string, examples []string) {
	if len(examples) == 0 {
		return
	}
	fmt.Println(label)
	for _, name := range examples[:min(len(examples), 10)] {
		fmt.Printf("  %s\n", strconvQuote(name))
	}
	if len(examples) > 10 {
		fmt.Println("  " + i18n.T("additional examples omitted"))
	}
}

func strconvQuote(value string) string { return fmt.Sprintf("%q", value) }
