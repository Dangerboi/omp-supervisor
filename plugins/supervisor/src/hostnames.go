package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

// hostNote is text that a host or ssh had a part in, kept as said; an answer shows it through a hostView, which
// takes out the names its caller may not use. Only such text is filtered: never an agent's own report or an
// answer's machine field.
type hostNote struct {
	Machine string `json:"machine,omitempty"`
	Text    string `json:"text,omitempty"`
}

func (j *Job) hostWarnsLocked(warnings []string) {
	for _, text := range warnings {
		j.Sync.addWarningsLocked(j.Machine, hostText(text))
	}
}

func (s *jobSync) addWarningsLocked(machine string, warnings ...string) {
	for _, text := range warnings {
		if !slices.ContainsFunc(s.Warnings, func(n hostNote) bool { return n.Text == text }) {
			s.Warnings = append(s.Warnings, hostNote{machine, text})
		}
	}
}

func (j *Job) hostReportLocked(report string) {
	j.Report, j.ReportFrom = report, j.Machine
}

func (j *Job) quotedLocked(text string) hostNote { return hostNote{j.ReportFrom, text} }

func (r *CronRun) errorNote() hostNote  { return hostNote{r.ErrorFrom, r.Error} }
func (r *CronRun) reportNote() hostNote { return hostNote{r.ReportFrom, r.Report} }
func (s *Schedule) errorNote() hostNote { return hostNote{s.ErrorFrom, s.Error} }

func (j *Job) pinHostReportLocked(report string) {
	j.hostReportLocked(report)
	j.reportPinned = true
}

const withheldHostText = "(withheld: the Supervisor cannot read its machines or policy file, so it cannot tell which host names you may see)"

type hostView struct {
	caller callerIdentity
	loaded bool
	hide   func(string) string
	err    error
}

func viewFor(caller callerIdentity) *hostView { return &hostView{caller: caller} }

func (v *hostView) clean(text string) string {
	if text == "" {
		return ""
	}
	if !v.loaded {
		v.loaded = true
		v.hide, v.err = hiddenHosts(context.Background(), v.caller)
	}
	switch {
	case v.err != nil:
		return withheldHostText
	case v.hide != nil:
		return v.hide(text)
	}
	return text
}

// Every JSON answer must be made by jsonToolResult, jsonResult or hostView.result, which show the host texts in it
// to the caller.
func jsonToolResult(ctx context.Context, payload any) (*mcp.CallToolResult, error) {
	return viewFor(callerFrom(ctx)).result(payload)
}

func jsonResult(ctx context.Context, payload any) (*mcp.CallToolResult, error) {
	return textAnswer(json.MarshalIndent(viewFor(callerFrom(ctx)).show(payload), "", "  "))
}

func (v *hostView) result(payload any) (*mcp.CallToolResult, error) {
	return textAnswer(json.Marshal(v.show(payload)))
}

func textAnswer(data []byte, err error) (*mcp.CallToolResult, error) {
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("marshal error: %v", err)), nil
	}
	return mcp.NewToolResultText(string(data)), nil
}

func (v *hostView) text(note hostNote) string {
	if note.Machine == "" {
		return note.Text
	}
	return v.clean(note.Text)
}

// A map is changed in place, but only where it holds a note, since an answer can share maps with a stored record.
func (v *hostView) show(value any) any {
	switch t := value.(type) {
	case hostNote:
		return v.text(t)
	case []hostNote:
		texts := make([]string, len(t))
		for i, note := range t {
			texts[i] = v.text(note)
		}
		return texts
	case CronRun:
		t.Error, t.Report = v.text(t.errorNote()), v.text(t.reportNote())
		return t
	case []CronRun:
		for i := range t {
			t[i] = v.show(t[i]).(CronRun)
		}
	case retainedJobsPage:
		for _, row := range t.Jobs {
			v.show(row.Sync)
		}
	case map[string]any:
		for key, item := range t {
			switch item.(type) {
			case hostNote, []hostNote, CronRun:
				t[key] = v.show(item)
			default:
				v.show(item)
			}
		}
	case []map[string]any:
		for _, row := range t {
			v.show(row)
		}
	}
	return value
}

type hostFault interface {
	error
	quotesHost()
}

func (*hostUnreachable) quotesHost() {}
func (*hostError) quotesHost()       {}

type hostSaid struct{ error }

func (e hostSaid) Unwrap() error { return e.error }
func (hostSaid) quotesHost()     {}

func quotesHost(err error) bool {
	var quoting hostFault
	return errors.As(err, &quoting)
}

func errorText(caller callerIdentity, err error) string {
	if quotesHost(err) {
		return viewFor(caller).clean(err.Error())
	}
	return err.Error()
}

func toolError(ctx context.Context, err error) *mcp.CallToolResult {
	return mcp.NewToolResultError(errorText(callerFrom(ctx), err))
}

type sshResolved struct {
	hostname string
	jumps    []string
	at       time.Time
}

const sshResolvedTTL = 10 * time.Minute

var sshResolutions sync.Map

func hostPart(destination string) string {
	destination = destination[strings.LastIndexByte(destination, '@')+1:]
	if host, _, err := net.SplitHostPort(destination); err == nil {
		return host
	}
	return destination
}

func sshResolve(ctx context.Context, target *remoteMachine) sshResolved {
	args, err := remoteSSHArgs(target)
	if err != nil {
		return sshResolved{}
	}
	key := strings.Join(args, "\x00")
	if cached, ok := sshResolutions.Load(key); ok && time.Since(cached.(sshResolved).at) < sshResolvedTTL {
		return cached.(sshResolved)
	}
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	config, err := exec.CommandContext(call, "ssh", append([]string{"-G"}, args...)...).Output()
	if ctx.Err() != nil {
		return sshResolved{}
	}
	found := sshResolved{at: time.Now()}
	if err != nil {
		config = nil
	}
	for _, line := range strings.Split(string(config), "\n") {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch {
		case name == "hostname":
			found.hostname = value
		case name == "proxyjump" && value != "none":
			for _, jump := range strings.Split(value, ",") {
				found.jumps = append(found.jumps, hostPart(jump))
			}
		}
	}
	sshResolutions.Store(key, found)
	return found
}

func hostVia(ctx context.Context, target *remoteMachine) []string {
	if target.Via != "" {
		return []string{target.Via}
	}
	return sshResolve(ctx, target).jumps
}

func hiddenHosts(ctx context.Context, caller callerIdentity) (func(string) string, error) {
	targets, err := loadRemoteMachines()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	visible, err := seenBy(caller, targets)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(slices.Collect(maps.Keys(targets)), func(alias string) bool { return !visible(alias) }) {
		return nil, nil
	}
	own, jumps, shown := map[string]bool{}, map[string]bool{}, map[string]bool{}
	shownJumps := map[string]bool{}
	for alias, target := range targets {
		names, through := own, jumps
		if visible(alias) {
			names, through = shown, shownJumps
		}
		resolved := sshResolve(ctx, &target)
		for _, name := range []string{alias, target.SSHHost, hostPart(target.SSHHost), resolved.hostname} {
			names[name] = true
		}
		for _, name := range append([]string{hostPart(target.Via)}, resolved.jumps...) {
			through[name] = true
		}
	}
	for name := range jumps {
		if !shownJumps[name] {
			own[name] = true
		}
	}
	var patterns []string
	for name := range own {
		if len(name) > 1 && !shown[name] {
			patterns = append(patterns, regexp.QuoteMeta(name))
		}
	}
	if len(patterns) == 0 {
		return nil, nil
	}
	slices.SortFunc(patterns, func(a, b string) int { return cmp.Or(len(b)-len(a), strings.Compare(a, b)) })
	names := regexp.MustCompile(`\b(?:` + strings.Join(patterns, "|") + `)\b`)
	return func(text string) string { return names.ReplaceAllLiteralString(text, "another host") }, nil
}
