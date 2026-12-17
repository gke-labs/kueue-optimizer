// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// newFlagSet constructs a pflag.FlagSet with ContinueOnError and insertion-order help output.
func newFlagSet(name string, out io.Writer) *pflag.FlagSet {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.SortFlags = false
	if out != nil {
		fs.Usage = func() {
			fs.PrintDefaults()
		}
	}
	return fs
}

// parseFlags parses args against fs, writing usage to stdout on -h/--help (exit 0)
// or errors to stderr on invalid input (exit 2). Returns (handled, exitCode).
func parseFlags(fs *pflag.FlagSet, args []string, stdout, stderr io.Writer, usageHeader string) (bool, int) {
	err := fs.Parse(args)
	if err == nil {
		return false, 0
	}
	if errors.Is(err, pflag.ErrHelp) {
		printFlagUsage(stdout, usageHeader, fs)
		return true, 0
	}
	fmt.Fprintf(stderr, "ERROR: %v\n", err)
	return true, 2
}

func printFlagUsage(w io.Writer, header string, fs *pflag.FlagSet) {
	if header != "" {
		fmt.Fprintln(w, strings.TrimRight(header, "\n"))
		fmt.Fprintln(w, "")
	}
	if fs != nil {
		usages := fs.FlagUsages()
		if strings.TrimSpace(usages) != "" {
			fmt.Fprintln(w, "Flags:")
			fmt.Fprint(w, usages)
		}
	}
}

// boolOptFlag implements pflag.Value for tristate *bool flags supporting both
// --foo / --no-foo and --foo=true / --foo=false with last-flag-wins semantics.
type boolOptFlag struct {
	dst    **bool
	invert bool
}

func (b *boolOptFlag) String() string {
	if b.dst == nil || *b.dst == nil {
		return "false"
	}
	v := **b.dst
	if b.invert {
		v = !v
	}
	return strconv.FormatBool(v)
}

func (b *boolOptFlag) Set(raw string) error {
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid boolean value %q: %w", raw, err)
	}
	if b.invert {
		v = !v
	}
	val := v
	*b.dst = &val
	return nil
}

func (b *boolOptFlag) Type() string { return "bool" }

// addBoolOptFlag registers --<name> and --no-<name> backed by the same *bool pointer.
func addBoolOptFlag(fs *pflag.FlagSet, dst **bool, name, usage string) {
	pos := fs.VarPF(&boolOptFlag{dst: dst, invert: false}, name, "", usage)
	pos.NoOptDefVal = "true"
	neg := fs.VarPF(&boolOptFlag{dst: dst, invert: true}, "no-"+name, "", fmt.Sprintf("Disable --%s", name))
	neg.NoOptDefVal = "true"
}

// boolPairFlag implements pflag.Value for concrete bool flags with --foo / --no-foo pairs.
type boolPairFlag struct {
	dst    *bool
	invert bool
}

func (b *boolPairFlag) String() string {
	if b.dst == nil {
		return "false"
	}
	v := *b.dst
	if b.invert {
		v = !v
	}
	return strconv.FormatBool(v)
}

func (b *boolPairFlag) Set(raw string) error {
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid boolean value %q: %w", raw, err)
	}
	if b.invert {
		v = !v
	}
	*b.dst = v
	return nil
}

func (b *boolPairFlag) Type() string { return "bool" }

// addBoolPairFlag registers --<name> and --no-<name> backed by a concrete bool with default def.
func addBoolPairFlag(fs *pflag.FlagSet, dst *bool, name string, def bool, usage string) {
	*dst = def
	pos := fs.VarPF(&boolPairFlag{dst: dst, invert: false}, name, "", usage)
	pos.NoOptDefVal = "true"
	pos.DefValue = strconv.FormatBool(def)
	neg := fs.VarPF(&boolPairFlag{dst: dst, invert: true}, "no-"+name, "", fmt.Sprintf("Disable --%s", name))
	neg.NoOptDefVal = "true"
	neg.DefValue = strconv.FormatBool(!def)
}

// addBoolPairAlias registers --<alias> and --no-<alias> pointing to the same bool variable.
func addBoolPairAlias(fs *pflag.FlagSet, dst *bool, alias, canonical string) {
	pos := fs.VarPF(&boolPairFlag{dst: dst, invert: false}, alias, "", fmt.Sprintf("Alias for --%s", canonical))
	pos.NoOptDefVal = "true"
	neg := fs.VarPF(&boolPairFlag{dst: dst, invert: true}, "no-"+alias, "", fmt.Sprintf("Alias for --no-%s", canonical))
	neg.NoOptDefVal = "true"
}

// preprocessPairedBoolFlags rewrites --no-<name> tokens (before "--") into --<name>=false
// (or --<name>=true for --no-<name>=false) while preserving option values of value-taking flags.
func preprocessPairedBoolFlags(args []string, pairedNames map[string]bool, valueFlags map[string]bool) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			out = append(out, args[i:]...)
			break
		}
		if strings.HasPrefix(tok, "--no-") {
			body := strings.TrimPrefix(tok, "--no-")
			name, eqVal, hasEq := strings.Cut(body, "=")
			if pairedNames[name] {
				if !hasEq {
					out = append(out, "--"+name+"=false")
					continue
				}
				if b, err := strconv.ParseBool(strings.TrimSpace(eqVal)); err == nil {
					out = append(out, "--"+name+"="+strconv.FormatBool(!b))
					continue
				}
			}
		}
		out = append(out, tok)
		if strings.HasPrefix(tok, "-") && !strings.ContainsRune(tok, '=') && valueFlags[tok] && i+1 < len(args) {
			i++
			out = append(out, args[i])
		}
	}
	return out
}

// constStringFlag sets *dst to val when the bare boolean-style flag is supplied.
type constStringFlag struct {
	dst *string
	val string
}

func (c *constStringFlag) String() string { return "false" }

func (c *constStringFlag) Set(raw string) error {
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid boolean value %q: %w", raw, err)
	}
	if b {
		*c.dst = c.val
	}
	return nil
}

func (c *constStringFlag) Type() string { return "bool" }

func addConstStringFlag(fs *pflag.FlagSet, dst *string, name, val, usage string) {
	f := fs.VarPF(&constStringFlag{dst: dst, val: val}, name, "", usage)
	f.NoOptDefVal = "true"
}

// optIntFlag implements pflag.Value for optional *int flags.
type optIntFlag struct {
	dst **int
}

func (o *optIntFlag) String() string {
	if o.dst == nil || *o.dst == nil {
		return ""
	}
	return strconv.Itoa(**o.dst)
}

func (o *optIntFlag) Set(raw string) error {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid integer value %q: %w", raw, err)
	}
	*o.dst = &v
	return nil
}

func (o *optIntFlag) Type() string { return "int" }

func addOptIntFlag(fs *pflag.FlagSet, dst **int, name, shorthand, usage string) {
	fs.VarPF(&optIntFlag{dst: dst}, name, shorthand, usage)
}

// optFloat64Flag implements pflag.Value for optional *float64 flags.
type optFloat64Flag struct {
	dst **float64
}

func (o *optFloat64Flag) String() string {
	if o.dst == nil || *o.dst == nil {
		return ""
	}
	return strconv.FormatFloat(**o.dst, 'g', -1, 64)
}

func (o *optFloat64Flag) Set(raw string) error {
	v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return fmt.Errorf("invalid float value %q: %w", raw, err)
	}
	*o.dst = &v
	return nil
}

func (o *optFloat64Flag) Type() string { return "float64" }

func addOptFloat64Flag(fs *pflag.FlagSet, dst **float64, name, usage string) {
	fs.VarPF(&optFloat64Flag{dst: dst}, name, "", usage)
}

// addStringAlias binds an alias flag to the same string variable as canonical.
func addStringAlias(fs *pflag.FlagSet, dst *string, alias, canonical string) {
	fs.StringVar(dst, alias, *dst, fmt.Sprintf("Alias for --%s", canonical))
}

// addBoolAlias binds an alias bool flag to the same bool variable as canonical.
func addBoolAlias(fs *pflag.FlagSet, dst *bool, alias, canonical string) {
	fs.BoolVar(dst, alias, *dst, fmt.Sprintf("Alias for --%s", canonical))
}

// addIntAlias binds an alias int flag to the same int variable as canonical.
func addIntAlias(fs *pflag.FlagSet, dst *int, alias, canonical string) {
	fs.IntVar(dst, alias, *dst, fmt.Sprintf("Alias for --%s", canonical))
}

// addFloat64Alias binds an alias float64 flag to the same float64 variable as canonical.
func addFloat64Alias(fs *pflag.FlagSet, dst *float64, alias, canonical string) {
	fs.Float64Var(dst, alias, *dst, fmt.Sprintf("Alias for --%s", canonical))
}

// argvBeforeDoubleDash returns all tokens preceding the first "--" separator.
func argvBeforeDoubleDash(args []string) []string {
	for i, tok := range args {
		if tok == "--" {
			return args[:i]
		}
	}
	return args
}

// hasExplicitFlag reports whether any flag in names appears before "--" in args.
func hasExplicitFlag(args []string, names ...string) bool {
	before := argvBeforeDoubleDash(args)
	for _, tok := range before {
		for _, name := range names {
			if tok == name || strings.HasPrefix(tok, name+"=") {
				return true
			}
		}
	}
	return false
}

// validateChoice verifies val is one of allowed (optionally lowercasing first).
func validateChoice(flagName, val string, allowed []string, caseInsensitive bool) (string, error) {
	v := strings.TrimSpace(val)
	if caseInsensitive {
		v = strings.ToLower(v)
	}
	for _, a := range allowed {
		if v == a {
			return v, nil
		}
	}
	return "", fmt.Errorf("invalid value %q for %s (choose from: %s)", val, flagName, strings.Join(allowed, ", "))
}

type queueingFairSharingTarget struct {
	queueingMode          *string
	fairSharing           **bool
	fairSharingStrategies *string
	admissionFairSharing  **bool
	afsUsageHalfLife      *string
	afsSamplingInterval   *string
	afsResourceWeights    *string
}

func addQueueingAndFairSharingFlags(fs *pflag.FlagSet, t queueingFairSharingTarget, includeAFS bool) {
	fs.StringVar(t.queueingMode, "queueing-mode", *t.queueingMode,
		"ClusterQueue queueing strategy: StrictFIFO (strict-fifo) or BestEffortFIFO (best-effort)")
	addStringAlias(fs, t.queueingMode, "queueing-strategy", "queueing-mode")
	addStringAlias(fs, t.queueingMode, "mode", "queueing-mode")
	addStringAlias(fs, t.queueingMode, "strategy", "queueing-mode")
	addConstStringFlag(fs, t.queueingMode, "strict-fifo", "StrictFIFO", "Shorthand for --queueing-mode StrictFIFO")
	addConstStringFlag(fs, t.queueingMode, "best-effort", "BestEffortFIFO", "Shorthand for --queueing-mode BestEffortFIFO")
	addConstStringFlag(fs, t.queueingMode, "best-effort-fifo", "BestEffortFIFO", "Alias for --best-effort")

	addBoolOptFlag(fs, t.fairSharing, "fair-sharing",
		"Enable Preemption-Based Fair Sharing in Kueue controller config (--no-fair-sharing disables)")
	fs.StringVar(t.fairSharingStrategies, "fair-sharing-strategies", *t.fairSharingStrategies,
		"Comma-separated Kueue fairSharing.preemptionStrategies override")

	if includeAFS {
		addBoolOptFlag(fs, t.admissionFairSharing, "admission-fair-sharing",
			"Enable or disable Kueue admissionFairSharing in controller_manager_config.yaml")
		fs.StringVar(t.afsUsageHalfLife, "afs-usage-half-life", *t.afsUsageHalfLife,
			"Kueue admissionFairSharing.usageHalfLifeTime (scaled by 1/--speedup)")
		fs.StringVar(t.afsSamplingInterval, "afs-sampling-interval", *t.afsSamplingInterval,
			"Kueue admissionFairSharing.usageSamplingInterval (scaled by 1/--speedup)")
		fs.StringVar(t.afsResourceWeights, "afs-resource-weights", *t.afsResourceWeights,
			"Comma-separated admissionFairSharing.resourceWeights (e.g. 'google.com/tpu=1,cpu=0')")
	}
}

func addResourceProfileFlag(fs *pflag.FlagSet, dst *string, usage string) {
	if usage == "" {
		usage = fmt.Sprintf(
			"Host-cluster container request profile: 'default' or 'small' (default: %s, or CHAMBER_RESOURCE_PROFILE env)",
			schema.DefaultResourceProfile,
		)
	}
	fs.StringVar(dst, "resource-profile", *dst, usage)
}

// splitCSVPreserveEmpty splits a comma-separated CLI value into trimmed slots preserving empty slots.
// Returns nil when val is blank/whitespace-only.
func splitCSVPreserveEmpty(val string) []string {
	if strings.TrimSpace(val) == "" {
		return nil
	}
	raw := strings.Split(val, ",")
	parts := make([]string, len(raw))
	for i, p := range raw {
		parts[i] = strings.TrimSpace(p)
	}
	return parts
}
