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

package schema

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
)

type suffixFactor struct {
	suffix string
	factor float64
}

var binarySIFactorList = []suffixFactor{
	{"Ki", 1024.0},
	{"Mi", 1024.0 * 1024.0},
	{"Gi", 1024.0 * 1024.0 * 1024.0},
	{"Ti", 1024.0 * 1024.0 * 1024.0 * 1024.0},
	{"Pi", 1024.0 * 1024.0 * 1024.0 * 1024.0 * 1024.0},
	{"Ei", 1024.0 * 1024.0 * 1024.0 * 1024.0 * 1024.0 * 1024.0},
}

var decimalSIFactorList = []suffixFactor{
	{"n", 1e-9},
	{"u", 1e-6},
	{"m", 1e-3},
	{"k", 1e3},
	{"K", 1e3},
	{"M", 1e6},
	{"G", 1e9},
	{"T", 1e12},
	{"P", 1e15},
	{"E", 1e18},
}

type suffixRat struct {
	suffix string
	mult   *big.Rat
}

var (
	binarySIRats  []suffixRat
	decimalSIRats []suffixRat
	binaryUnits   []struct {
		suffix string
		bytes  *big.Int
	}
)

func init() {
	kibi := big.NewInt(1024)
	cur := big.NewInt(1)
	for _, suf := range []string{"Ki", "Mi", "Gi", "Ti", "Pi", "Ei"} {
		cur = new(big.Int).Mul(cur, kibi)
		binarySIRats = append(binarySIRats, suffixRat{suf, new(big.Rat).SetInt(cur)})
	}
	decimalSIRats = []suffixRat{
		{"n", big.NewRat(1, 1_000_000_000)},
		{"u", big.NewRat(1, 1_000_000)},
		{"m", big.NewRat(1, 1_000)},
		{"k", big.NewRat(1_000, 1)},
		{"K", big.NewRat(1_000, 1)},
		{"M", big.NewRat(1_000_000, 1)},
		{"G", big.NewRat(1_000_000_000, 1)},
		{"T", big.NewRat(1_000_000_000_000, 1)},
		{"P", big.NewRat(1_000_000_000_000_000, 1)},
		{"E", big.NewRat(1_000_000_000_000_000_000, 1)},
	}
	binaryUnits = []struct {
		suffix string
		bytes  *big.Int
	}{
		{"Ti", new(big.Int).Lsh(big.NewInt(1), 40)},
		{"Gi", new(big.Int).Lsh(big.NewInt(1), 30)},
		{"Mi", new(big.Int).Lsh(big.NewInt(1), 20)},
		{"Ki", new(big.Int).Lsh(big.NewInt(1), 10)},
	}
}

// ParseK8sQuantity parses a Kubernetes resource quantity into standard base units:
// memory / ephemeral-storage -> GiB; cpu -> cores; all other resources -> scalar base units.
func ParseK8sQuantity(raw any, resourceName string) float64 {
	if raw == nil {
		return 0.0
	}
	if _, isBool := raw.(bool); isBool {
		return 0.0
	}
	if val, ok := rawNumericToFloat(raw); ok {
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0.0
		}
		if resourceName == "memory" || resourceName == "ephemeral-storage" {
			return val / (1024.0 * 1024.0 * 1024.0)
		}
		return val
	}
	rawStr, ok := raw.(string)
	if !ok {
		rawStr = fmt.Sprint(raw)
	}
	s := strings.TrimSpace(strings.Trim(strings.TrimSpace(rawStr), "\"'"))
	if s == "" {
		return 0.0
	}
	factor := 1.0
	numStr := s
	matched := false
	for _, sf := range binarySIFactorList {
		if strings.HasSuffix(s, sf.suffix) {
			numStr = s[:len(s)-len(sf.suffix)]
			factor = sf.factor
			matched = true
			break
		}
	}
	if !matched {
		for _, sf := range decimalSIFactorList {
			if strings.HasSuffix(s, sf.suffix) {
				numStr = s[:len(s)-len(sf.suffix)]
				factor = sf.factor
				break
			}
		}
	}
	num, err := strconv.ParseFloat(numStr, 64)
	if err != nil {
		return 0.0
	}
	baseVal := num * factor
	if math.IsNaN(baseVal) || math.IsInf(baseVal, 0) {
		return 0.0
	}
	if resourceName == "memory" || resourceName == "ephemeral-storage" {
		return baseVal / (1024.0 * 1024.0 * 1024.0)
	}
	return baseVal
}

func ceilRat(r *big.Rat) *big.Int {
	quo, rem := new(big.Int).QuoRem(r.Num(), r.Denom(), new(big.Int))
	if rem.Sign() > 0 {
		quo.Add(quo, big.NewInt(1))
	}
	return quo
}

// MultiplyK8sQuantityExact multiplies a per-pod Kubernetes resource.Quantity by count with exact
// integer divisibility (Amount % count == 0), using exact big.Rat ceiling arithmetic.
func MultiplyK8sQuantityExact(raw any, count int, resourceName string) string {
	if count <= 0 {
		return "0"
	}
	var s string
	switch v := raw.(type) {
	case nil:
		return "0"
	case string:
		s = v
	case json.Number:
		s = v.String()
	case float64:
		s = strconv.FormatFloat(v, 'g', -1, 64)
	case float32:
		s = strconv.FormatFloat(float64(v), 'g', -1, 32)
	case PyFloat:
		s = strconv.FormatFloat(float64(v), 'g', -1, 64)
	default:
		s = fmt.Sprint(raw)
	}
	s = strings.TrimSpace(strings.Trim(strings.TrimSpace(s), "\"'"))
	if s == "" {
		return "0"
	}

	isBinary := false
	mult := big.NewRat(1, 1)
	numStr := s
	matched := false
	for _, sr := range binarySIRats {
		if strings.HasSuffix(s, sr.suffix) {
			numStr = s[:len(s)-len(sr.suffix)]
			mult = sr.mult
			isBinary = true
			matched = true
			break
		}
	}
	if !matched {
		for _, sr := range decimalSIRats {
			if strings.HasSuffix(s, sr.suffix) {
				numStr = s[:len(s)-len(sr.suffix)]
				mult = sr.mult
				break
			}
		}
	}

	var rat *big.Rat
	if !strings.Contains(numStr, "/") {
		if parsed, ok := new(big.Rat).SetString(numStr); ok {
			rat = new(big.Rat).Mul(parsed, mult)
		}
	}
	if rat == nil {
		fallback := ParseK8sQuantity(raw, resourceName)
		rat, _ = new(big.Rat).SetString(strconv.FormatFloat(fallback, 'g', -1, 64))
		if rat == nil {
			rat = new(big.Rat)
		}
		if resourceName == "memory" || resourceName == "ephemeral-storage" {
			rat.Mul(rat, new(big.Rat).SetInt(new(big.Int).Lsh(big.NewInt(1), 30)))
			isBinary = true
		}
	}

	bigCount := big.NewInt(int64(count))
	if resourceName == "cpu" {
		milli := new(big.Rat).Mul(rat, big.NewRat(1000, 1))
		perPodMcpu := ceilRat(milli)
		totMcpu := new(big.Int).Mul(perPodMcpu, bigCount)
		q, r := new(big.Int).QuoRem(totMcpu, big.NewInt(1000), new(big.Int))
		if r.Sign() == 0 {
			return q.String()
		}
		return totMcpu.String() + "m"
	}

	perPodUnits := ceilRat(rat)
	totUnits := new(big.Int).Mul(perPodUnits, bigCount)
	if isBinary || resourceName == "memory" || resourceName == "ephemeral-storage" || strings.HasPrefix(resourceName, "hugepages-") {
		if totUnits.Sign() > 0 {
			for _, u := range binaryUnits {
				q, r := new(big.Int).QuoRem(totUnits, u.bytes, new(big.Int))
				if r.Sign() == 0 {
					return q.String() + u.suffix
				}
			}
		}
	}
	return totUnits.String()
}

// FormatEpochISO formats a Unix epoch timestamp in UTC ISO-8601 format, or "n/a" when nil/non-finite.
func FormatEpochISO(epoch *float64, microsecondPrecision bool) string {
	if epoch == nil || math.IsNaN(*epoch) || math.IsInf(*epoch, 0) {
		return "n/a"
	}
	totalMicros := int64(math.RoundToEven(*epoch * 1e6))
	sec := totalMicros / 1_000_000
	usec := totalMicros % 1_000_000
	if usec < 0 {
		usec += 1_000_000
		sec--
	}
	t := time.Unix(sec, usec*1000).UTC()
	base := t.Format("2006-01-02T15:04:05")
	if microsecondPrecision {
		return fmt.Sprintf("%s.%06dZ", base, usec)
	}
	if usec != 0 {
		return fmt.Sprintf("%s.%03dZ", base, usec/1000)
	}
	return base + "Z"
}

// FormatDurationHMS formats seconds as MM:SS or HH:MM:SS.
func FormatDurationHMS(seconds float64) string {
	if seconds < 0 {
		seconds = 0.0
	}
	totalSec := int64(math.RoundToEven(seconds))
	hrs := totalSec / 3600
	rem := totalSec % 3600
	mins := rem / 60
	secs := rem % 60
	if hrs > 0 {
		return fmt.Sprintf("%02d:%02d:%02d", hrs, mins, secs)
	}
	return fmt.Sprintf("%02d:%02d", mins, secs)
}

// FormatDurationHuman formats seconds into human-readable seconds / minutes / hours text.
func FormatDurationHuman(sec float64) string {
	if sec < 0 {
		sec = 0.0
	}
	if sec == 0 {
		return "0s"
	}
	if sec < 60 {
		return fmt.Sprintf("%.1fs", sec)
	}
	if sec < 3600 {
		return fmt.Sprintf("%.1fs (%.1fm)", sec, sec/60.0)
	}
	return fmt.Sprintf("%ss (%.2fh / %s)", FormatCommaFloat(sec, 1), sec/3600.0, FormatDurationHMS(sec))
}

// FormatDurationShort formats seconds compactly for tables and labels.
func FormatDurationShort(sec float64) string {
	if sec < 0 {
		sec = 0.0
	}
	if sec < 60 {
		if sec < 10 {
			return fmt.Sprintf("%.1fs", sec)
		}
		return fmt.Sprintf("%.0fs", sec)
	}
	if sec < 3600 {
		return fmt.Sprintf("%.0fs (%.1fm)", sec, sec/60.0)
	}
	return fmt.Sprintf("%.0fs (%.2fh)", sec, sec/3600.0)
}

// FormatPodExecutionSeconds formats pod execution time in plain numeric seconds, clamped to minSeconds (default 0.1).
func FormatPodExecutionSeconds(seconds, minSeconds float64) string {
	if minSeconds <= 0 {
		minSeconds = 0.1
	}
	clamped := math.Max(minSeconds, seconds)
	if clamped == math.Trunc(clamped) && !math.IsInf(clamped, 0) {
		return fmt.Sprintf("%.0f", clamped)
	}
	formatted := strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.3f", clamped), "0"), ".")
	if formatted == "" || formatted == "-" {
		return "0.1"
	}
	return formatted
}

// ComputePercentile computes the q-th percentile (0..1) on a sorted slice via linear interpolation.
func ComputePercentile(sortedVals []float64, q, emptyDefault float64) float64 {
	n := len(sortedVals)
	if n == 0 {
		return emptyDefault
	}
	if n == 1 {
		return sortedVals[0]
	}
	pos := q * float64(n-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sortedVals[lo]
	}
	weight := pos - float64(lo)
	return sortedVals[lo]*(1.0-weight) + sortedVals[hi]*weight
}

// SummarizeSamples returns (p50, p90, p99, avg, true) for finite samples, or ok=false when empty.
func SummarizeSamples(values []float64) (p50, p90, p99, avg float64, ok bool) {
	finite := make([]float64, 0, len(values))
	for _, v := range values {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			finite = append(finite, v)
		}
	}
	if len(finite) == 0 {
		return 0, 0, 0, 0, false
	}
	slices.Sort(finite)
	sum := 0.0
	for _, v := range finite {
		sum += v
	}
	return ComputePercentile(finite, 0.50, math.NaN()),
		ComputePercentile(finite, 0.90, math.NaN()),
		ComputePercentile(finite, 0.99, math.NaN()),
		sum / float64(len(finite)),
		true
}

// SummaryStats holds descriptive statistics returned by CalcSummaryStats.
type SummaryStats struct {
	Count float64 `json:"count"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P90   float64 `json:"p90"`
	P99   float64 `json:"p99"`
	Avg   float64 `json:"avg"`
	Max   float64 `json:"max"`
	Sum   float64 `json:"sum"`
}

// ToMap returns the stats as a string-keyed map matching Python's calc_summary_stats dict.
func (s SummaryStats) ToMap() map[string]float64 {
	return map[string]float64{
		"count": s.Count,
		"min":   s.Min,
		"p50":   s.P50,
		"p90":   s.P90,
		"p99":   s.P99,
		"avg":   s.Avg,
		"max":   s.Max,
		"sum":   s.Sum,
	}
}

// CalcSummaryStats returns count, min, p50, p90, p99, avg, max, and sum for finite values.
func CalcSummaryStats(vals []float64) SummaryStats {
	finite := make([]float64, 0, len(vals))
	for _, v := range vals {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			finite = append(finite, v)
		}
	}
	if len(finite) == 0 {
		return SummaryStats{}
	}
	slices.Sort(finite)
	total := 0.0
	for _, v := range finite {
		total += v
	}
	return SummaryStats{
		Count: float64(len(finite)),
		Min:   finite[0],
		P50:   ComputePercentile(finite, 0.50, 0.0),
		P90:   ComputePercentile(finite, 0.90, 0.0),
		P99:   ComputePercentile(finite, 0.99, 0.0),
		Avg:   total / float64(len(finite)),
		Max:   finite[len(finite)-1],
		Sum:   total,
	}
}

// FormatCommaDigits inserts ASCII comma thousands separators into a non-negative integer digit string.
func FormatCommaDigits(intPart string) string {
	if len(intPart) <= 3 {
		return intPart
	}
	var b strings.Builder
	rem := len(intPart) % 3
	if rem == 0 {
		rem = 3
	}
	b.WriteString(intPart[:rem])
	for i := rem; i < len(intPart); i += 3 {
		b.WriteByte(',')
		b.WriteString(intPart[i : i+3])
	}
	return b.String()
}

// FormatCommaInt formats n in base-10 with comma thousands separators.
func FormatCommaInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	if n < 0 {
		return "-" + FormatCommaDigits(s[1:])
	}
	return FormatCommaDigits(s)
}

// FormatCommaFloat formats v with prec decimal places and comma thousands separators.
func FormatCommaFloat(v float64, prec int) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return strconv.FormatFloat(v, 'f', prec, 64)
	}
	raw := strconv.FormatFloat(v, 'f', prec, 64)
	neg := strings.HasPrefix(raw, "-")
	if neg {
		raw = raw[1:]
	}
	intPart, fracPart, hasDot := strings.Cut(raw, ".")
	out := FormatCommaDigits(intPart)
	if hasDot {
		out += "." + fracPart
	}
	if neg {
		return "-" + out
	}
	return out
}

func formatRoundedCommaInt(val float64) string {
	rounded := math.RoundToEven(val)
	if !math.IsNaN(rounded) && !math.IsInf(rounded, 0) &&
		rounded >= float64(math.MinInt64) && rounded < float64(math.MaxInt64) {
		return FormatCommaInt(int64(rounded))
	}
	return FormatCommaFloat(rounded, 0)
}

// FormatResourceQuantity formats a parsed resource quantity (cores, GiB, or count) into readable text.
func FormatResourceQuantity(val float64, resourceName string, showTiBParen bool) string {
	if resourceName == "memory" || resourceName == "ephemeral-storage" {
		if math.Abs(val) >= 1024.0*10.0 {
			tib := val / 1024.0
			roundedTiB := math.RoundToEven(tib*10.0) / 10.0
			if showTiBParen && math.Abs(tib-roundedTiB) < 0.05 {
				return fmt.Sprintf("%s GiB (%s TiB)", FormatCommaFloat(val, 0), FormatCommaFloat(tib, 1))
			}
			if !showTiBParen {
				return fmt.Sprintf("%s TiB", FormatCommaFloat(tib, 1))
			}
		}
		if math.Abs(val-math.RoundToEven(val)) < 1e-2 {
			return fmt.Sprintf("%s GiB", formatRoundedCommaInt(val))
		}
		return fmt.Sprintf("%s GiB", FormatCommaFloat(val, 2))
	}
	if resourceName == "cpu" {
		if math.Abs(val-math.RoundToEven(val)) < 1e-2 {
			return fmt.Sprintf("%s cores", formatRoundedCommaInt(val))
		}
		return fmt.Sprintf("%s cores", FormatCommaFloat(val, 2))
	}
	if math.Abs(val-math.RoundToEven(val)) < 1e-2 {
		return formatRoundedCommaInt(val)
	}
	return FormatCommaFloat(val, 2)
}

// FormatCompactSI formats val using compact B/M/k suffixes.
func FormatCompactSI(val float64) string {
	absV := math.Abs(val)
	if absV >= 1e9 {
		return fmt.Sprintf("%.2fB", val/1e9)
	}
	if absV >= 1e6 {
		return fmt.Sprintf("%.2fM", val/1e6)
	}
	if absV >= 1e4 {
		return fmt.Sprintf("%.2fk", val/1e3)
	}
	return fmt.Sprintf("%.1f", val)
}

// FormatNum formats numeric metric values with optional unit suffix or binary byte scaling.
func FormatNum(val float64, unit string, isBytes bool) string {
	if math.IsNaN(val) {
		return "n/a"
	}
	if math.IsInf(val, 0) {
		if val > 0 {
			return "+Inf"
		}
		return "-Inf"
	}
	absV := math.Abs(val)
	if isBytes && unit == "" {
		if absV == 0 {
			return "0.00B"
		}
		if absV >= 1024.0*1024.0*1024.0*1024.0 {
			return fmt.Sprintf("%.2fTi", val/(1024.0*1024.0*1024.0*1024.0))
		}
		if absV >= 1024.0*1024.0*1024.0 {
			return fmt.Sprintf("%.2fGi", val/(1024.0*1024.0*1024.0))
		}
		if absV >= 1024.0*1024.0 {
			return fmt.Sprintf("%.2fMi", val/(1024.0*1024.0))
		}
		if absV >= 1024.0 {
			return fmt.Sprintf("%.2fKi", val/1024.0)
		}
		return fmt.Sprintf("%.0fB", val)
	}
	if absV == 0 {
		return fmt.Sprintf("0.00%s", unit)
	}
	if absV >= 1e9 && unit == "" {
		return fmt.Sprintf("%.2fB", val/1e9)
	}
	if absV >= 1e6 && unit == "" {
		return fmt.Sprintf("%.2fM", val/1e6)
	}
	if absV < 0.01 {
		return fmt.Sprintf("%.4f%s", val, unit)
	}
	if absV >= 1000 && val == math.Trunc(val) {
		return fmt.Sprintf("%.0f%s", val, unit)
	}
	return fmt.Sprintf("%.2f%s", val, unit)
}

// FormatPct formats a percentage (0..100+) with two decimal places.
func FormatPct(val float64) string {
	if math.IsNaN(val) {
		return "n/a"
	}
	if math.IsInf(val, 0) {
		if val > 0 {
			return "+Inf"
		}
		return "-Inf"
	}
	return fmt.Sprintf("%.2f%%", val)
}
