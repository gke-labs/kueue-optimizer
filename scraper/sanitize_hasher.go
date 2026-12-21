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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"io"
	"log"
	"slices"
	"strings"
	"sync"
)

// HasherOptions configures SensitiveDataHasher construction.
type HasherOptions struct {
	ExtraLabels         []string
	AllowPlainLabels    []string
	LabelAllowlistMode  bool
	HashLabelKeys       bool
	Salt                []byte
	FullAnonymization   bool
	StrictAnonymization bool
	RecordDictionary    bool
}

// SensitiveDataHasher anonymizes workload/pod/job names and sensitive or workload-referencing
// label values across scraped infrastructure, workflow, and execution-time records.
type SensitiveDataHasher interface {
	IsEnabled() bool
	HashName(val string) string
	HashPodSetName(val string) string
	HashNameForKind(kind, name string) string
	ShouldHashLabel(key string) bool
	ShouldHashWorkloadLabel(key string) bool
}

// FullAnonymizer is an optional extension implemented by SensitiveDataHasher implementations
// that support --full-anonymization (ClusterQueues, Cohorts, LocalQueues, ResourceFlavors,
// Nodes, Topologies, and non-system Namespaces) via HashNameForKind.
type FullAnonymizer interface {
	SensitiveDataHasher
	IsFullAnonymization() bool
}

// StrictAnonymizer is an optional extension implemented by SensitiveDataHasher implementations
// that support --strict-anonymization (default-deny label values, custom key hashing outside
// kubernetes.io/ and kueue.x-k8s.io/, and WorkloadPriorityClass/PriorityClass/RuntimeClass hashing).
type StrictAnonymizer interface {
	SensitiveDataHasher
	IsStrictAnonymization() bool
}

// LabelKeyHasher is an optional extension implemented by SensitiveDataHasher implementations
// that support allowlist-based label anonymization (--hash-all-labels / --allow-plain-labels)
// and label key anonymization (--hash-label-keys).
type LabelKeyHasher interface {
	SensitiveDataHasher
	IsLabelAllowlistMode() bool
	IsHashLabelKeys() bool
	ShouldHashLabelKey(key string) bool
	HashLabelKey(key string) string
}

type sanitizeErrorRecorder interface {
	recordSanitizeError(err error)
	sanitizeError() error
}

type protectedValueHasher interface {
	registerProtectedValue(kind, val string)
	registerProtectedValues(kind string, vals []string)
	isProtectedValue(val string) bool
	protectedValueGen() uint64
}

type unrecordedNameHasher interface {
	hashNameUnrecorded(val string) string
}

type failureRuleHasher interface {
	hashFailurePolicyRuleName(val string) string
}

type dictionaryProvider interface {
	DictionaryEntries() []DictionaryEntry
	DictionaryNewEntriesSince(cursor int) ([]DictionaryEntry, int)
	DictionaryLen() int
}

func isFullAnonymization(h SensitiveDataHasher) bool {
	if fa, ok := h.(FullAnonymizer); ok {
		return fa.IsFullAnonymization()
	}
	return false
}

func isStrictAnonymization(h SensitiveDataHasher) bool {
	if sa, ok := h.(StrictAnonymizer); ok {
		return sa.IsStrictAnonymization()
	}
	return false
}

func isLabelAllowlistMode(h SensitiveDataHasher) bool {
	if lkh, ok := h.(LabelKeyHasher); ok {
		return lkh.IsLabelAllowlistMode()
	}
	return false
}

func isHashLabelKeys(h SensitiveDataHasher) bool {
	if lkh, ok := h.(LabelKeyHasher); ok {
		return lkh.IsHashLabelKeys()
	}
	return false
}

func hashLabelKeyIfNeeded(h SensitiveDataHasher, key string) string {
	if key == "" {
		return ""
	}
	if lkh, ok := h.(LabelKeyHasher); ok && lkh.IsHashLabelKeys() {
		return lkh.HashLabelKey(key)
	}
	return key
}

func recordSanitizeError(h SensitiveDataHasher, err error) {
	if err == nil {
		return
	}
	if rec, ok := h.(sanitizeErrorRecorder); ok {
		rec.recordSanitizeError(err)
	}
}

// SanitizeError returns the first fatal sanitization error recorded by h (for example,
// a nodeAffinity Gt/Lt numeric operator referencing a non-allowlisted label key).
func SanitizeError(h SensitiveDataHasher) error {
	if rec, ok := h.(sanitizeErrorRecorder); ok {
		return rec.sanitizeError()
	}
	return nil
}

type userAllowPlainLabelMatcher interface {
	matchesUserAllowPlainLabel(lowerKey string) bool
}

func isUserAllowPlainLabel(h SensitiveDataHasher, lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	if m, ok := h.(userAllowPlainLabelMatcher); ok {
		return m.matchesUserAllowPlainLabel(lowerKey)
	}
	return false
}

func hashKindName(h SensitiveDataHasher, kind, name string) string {
	if name == "" {
		return ""
	}
	return effectiveHasher(h).HashNameForKind(kind, name)
}

func registerProtectedName(h SensitiveDataHasher, kind, val string) {
	if pvh, ok := h.(protectedValueHasher); ok {
		pvh.registerProtectedValue(kind, val)
	}
}

func registerProtectedNames(h SensitiveDataHasher, kind string, vals []string) {
	if len(vals) == 0 {
		return
	}
	if pvh, ok := h.(protectedValueHasher); ok {
		pvh.registerProtectedValues(kind, vals)
	}
}

type protectedNameBatch struct {
	byKind map[string][]string
}

func (b *protectedNameBatch) add(kind, val string) {
	if val == "" {
		return
	}
	if b.byKind == nil {
		b.byKind = make(map[string][]string)
	}
	b.byKind[kind] = append(b.byKind[kind], val)
}

func (b *protectedNameBatch) flush(h SensitiveDataHasher) {
	if len(b.byKind) == 0 {
		return
	}
	for kind, vals := range b.byKind {
		registerProtectedNames(h, kind, vals)
	}
}

func isProtectedValue(h SensitiveDataHasher, val string) bool {
	if val == "" {
		return false
	}
	if pvh, ok := h.(protectedValueHasher); ok {
		return pvh.isProtectedValue(val)
	}
	return false
}

func protectedValueSetGen(h SensitiveDataHasher) uint64 {
	if pvh, ok := h.(protectedValueHasher); ok {
		return pvh.protectedValueGen()
	}
	return 0
}

func hashUnrecordedName(h SensitiveDataHasher, val string) string {
	if uh, ok := h.(unrecordedNameHasher); ok {
		return uh.hashNameUnrecorded(val)
	}
	return effectiveHasher(h).HashName(val)
}

func hashFailurePolicyRuleName(h SensitiveDataHasher, val string) string {
	if val == "" {
		return ""
	}
	if fr, ok := h.(failureRuleHasher); ok {
		return fr.hashFailurePolicyRuleName(val)
	}
	return strings.ReplaceAll(effectiveHasher(h).HashName(val), "-", "_")
}

// DictionaryEntries returns a deterministically sorted snapshot of all
// (anonymized, original) name mappings recorded by h (nil when recording is disabled).
func DictionaryEntries(h SensitiveDataHasher) []DictionaryEntry {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryEntries()
	}
	return nil
}

// DictionaryNewEntriesSince returns newly recorded dictionary mappings since cursor
// (sorted within the batch) along with the updated cursor.
func DictionaryNewEntriesSince(h SensitiveDataHasher, cursor int) ([]DictionaryEntry, int) {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryNewEntriesSince(cursor)
	}
	return nil, cursor
}

// DictionaryLen returns the number of recorded mappings in h without cloning or sorting.
func DictionaryLen(h SensitiveDataHasher) int {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryLen()
	}
	return 0
}

// NoopHasher implements SensitiveDataHasher, FullAnonymizer, and LabelKeyHasher as a pass-through
// no-op when hashing (--hash-names / --full-anonymization) is disabled.
type NoopHasher struct{}

// NewNoopHasher returns a SensitiveDataHasher that leaves all names and label values in plain text.
func NewNoopHasher() SensitiveDataHasher {
	return NoopHasher{}
}

func (NoopHasher) IsEnabled() bool {
	return false
}

func (NoopHasher) IsFullAnonymization() bool {
	return false
}

func (NoopHasher) IsStrictAnonymization() bool {
	return false
}

func (NoopHasher) IsLabelAllowlistMode() bool {
	return false
}

func (NoopHasher) IsHashLabelKeys() bool {
	return false
}

func (NoopHasher) ShouldHashLabelKey(_ string) bool {
	return false
}

func (NoopHasher) HashLabelKey(key string) string {
	return key
}

func (NoopHasher) HashName(val string) string {
	return val
}

func (NoopHasher) HashPodSetName(val string) string {
	return val
}

func (NoopHasher) HashNameForKind(_, name string) string {
	return name
}

func (NoopHasher) ShouldHashLabel(_ string) bool {
	return false
}

func (NoopHasher) ShouldHashWorkloadLabel(_ string) bool {
	return false
}

// hmacSensitiveDataHasher deterministically hashes resource names and sensitive label keys/values using
// per-run HMAC-SHA256 so low-entropy values (such as short team, project, customer, or job names)
// cannot be dictionary-guessed while preserving 1-to-1 matching across all scraped objects, names,
// and label selectors within a capture session.
type hmacSensitiveDataHasher struct {
	extraExactLabels    map[string]bool
	extraLabelPatterns  []string
	labelAllowlistMode  bool
	hashLabelKeys       bool
	allowPlainPatterns  []labelAllowlistPattern
	salt                []byte
	fullAnonymization   bool
	strictAnonymization bool
	dict                *hashDictionary
	protected           *protectedValueSet
	macPool             *sync.Pool
	errState            *sanitizeErrorState
}

// NewSensitiveDataHasher constructs a per-run HMAC-SHA256 SensitiveDataHasher with normalized
// --extra-hash-labels exact keys and "<domain>/*" domain prefixes and a 256-bit key
// (generated from OS CSPRNG when salt is empty).
func NewSensitiveDataHasher(extraLabels []string, salt []byte) SensitiveDataHasher {
	return NewSensitiveDataHasherWithOptions(HasherOptions{
		ExtraLabels: extraLabels,
		Salt:        salt,
	})
}

// NewSensitiveDataHasherWithOptions constructs a configurable per-run HMAC-SHA256 hasher
// supporting optional --full-anonymization, allowlist label anonymization, label key hashing,
// and dictionary recording.
func NewSensitiveDataHasherWithOptions(opts HasherOptions) SensitiveDataHasher {
	var (
		exactLabels   map[string]bool
		labelPatterns []string
	)
	for _, raw := range opts.ExtraLabels {
		entry := strings.ToLower(strings.TrimSpace(raw))
		if entry == "" {
			continue
		}
		if prefix, ok := strings.CutSuffix(entry, "/*"); ok {
			if prefix != "" && !slices.Contains(labelPatterns, prefix) {
				labelPatterns = append(labelPatterns, prefix)
			}
			continue
		}
		if exactLabels == nil {
			exactLabels = make(map[string]bool)
		}
		exactLabels[entry] = true
	}
	fullAnon := opts.FullAnonymization || opts.StrictAnonymization
	allowlistMode := opts.LabelAllowlistMode || opts.HashLabelKeys || opts.StrictAnonymization || len(opts.AllowPlainLabels) > 0
	var allowPatterns []labelAllowlistPattern
	seenAllow := make(map[string]bool)
	for _, raw := range opts.AllowPlainLabels {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		pat, err := parseLabelAllowlistPattern(trimmed)
		if err != nil {
			log.Printf("WARN ignoring invalid allow-plain-labels entry %q: %v", raw, err)
			continue
		}
		if !seenAllow[pat.raw] {
			seenAllow[pat.raw] = true
			allowPatterns = append(allowPatterns, pat)
		}
	}
	var key []byte
	if len(opts.Salt) > 0 {
		key = slices.Clone(opts.Salt)
	} else {
		key = NewRandomHashSalt()
	}
	var dict *hashDictionary
	if opts.RecordDictionary {
		dict = newHashDictionary()
	}
	var protected *protectedValueSet
	if fullAnon {
		protected = newProtectedValueSet()
	}
	macPool := &sync.Pool{
		New: func() any {
			return hmac.New(sha256.New, key)
		},
	}
	return &hmacSensitiveDataHasher{
		extraExactLabels:    exactLabels,
		extraLabelPatterns:  labelPatterns,
		labelAllowlistMode:  allowlistMode,
		hashLabelKeys:       opts.HashLabelKeys,
		allowPlainPatterns:  allowPatterns,
		salt:                key,
		fullAnonymization:   fullAnon,
		strictAnonymization: opts.StrictAnonymization,
		dict:                dict,
		protected:           protected,
		macPool:             macPool,
		errState:            &sanitizeErrorState{},
	}
}

func (h *hmacSensitiveDataHasher) effectiveSalt() []byte {
	if h != nil && len(h.salt) > 0 {
		return h.salt
	}
	return defaultProcessSalt
}

func (h *hmacSensitiveDataHasher) hmacSum(val string) [32]byte {
	var mac hash.Hash
	if h != nil && h.macPool != nil {
		mac = h.macPool.Get().(hash.Hash)
		mac.Reset()
		defer h.macPool.Put(mac)
	} else {
		mac = hmac.New(sha256.New, h.effectiveSalt())
	}
	_, _ = io.WriteString(mac, val)
	var sum [32]byte
	mac.Sum(sum[:0])
	return sum
}

func (h *hmacSensitiveDataHasher) IsEnabled() bool {
	return true
}

func (h *hmacSensitiveDataHasher) IsFullAnonymization() bool {
	return h.fullAnonymization
}

func (h *hmacSensitiveDataHasher) IsStrictAnonymization() bool {
	return h.strictAnonymization
}

func (h *hmacSensitiveDataHasher) IsLabelAllowlistMode() bool {
	return h.labelAllowlistMode
}

func (h *hmacSensitiveDataHasher) IsHashLabelKeys() bool {
	return h.hashLabelKeys || h.strictAnonymization
}

func (h *hmacSensitiveDataHasher) recordSanitizeError(err error) {
	h.errState.Record(err)
}

func (h *hmacSensitiveDataHasher) sanitizeError() error {
	return h.errState.Err()
}

func (h *hmacSensitiveDataHasher) matchesUserAllowPlainLabel(lowerKey string) bool {
	for _, pat := range h.allowPlainPatterns {
		if pat.matches(lowerKey) {
			return true
		}
	}
	return false
}

func (h *hmacSensitiveDataHasher) DictionaryEntries() []DictionaryEntry {
	return h.dict.Snapshot()
}

func (h *hmacSensitiveDataHasher) DictionaryNewEntriesSince(cursor int) ([]DictionaryEntry, int) {
	return h.dict.NewEntriesSince(cursor)
}

func (h *hmacSensitiveDataHasher) DictionaryLen() int {
	return h.dict.Len()
}

func (h *hmacSensitiveDataHasher) registerProtectedValue(kind, val string) {
	if !h.fullAnonymization {
		return
	}
	h.protected.Register(kind, val)
}

func (h *hmacSensitiveDataHasher) registerProtectedValues(kind string, vals []string) {
	if !h.fullAnonymization {
		return
	}
	h.protected.RegisterBatch(kind, vals)
}

func (h *hmacSensitiveDataHasher) isProtectedValue(val string) bool {
	if !h.fullAnonymization {
		return false
	}
	return h.protected.Contains(val)
}

func (h *hmacSensitiveDataHasher) protectedValueGen() uint64 {
	if !h.fullAnonymization {
		return 0
	}
	return h.protected.Gen()
}

func (h *hmacSensitiveDataHasher) hashNameUnrecorded(val string) string {
	if val == "" {
		return ""
	}
	sum := h.hmacSum(val)
	var buf [34]byte
	buf[0] = 'h'
	buf[1] = '-'
	hex.Encode(buf[2:], sum[:16])
	return string(buf[:])
}

func (h *hmacSensitiveDataHasher) hashFailurePolicyRuleName(val string) string {
	if val == "" {
		return ""
	}
	anon := strings.ReplaceAll(h.hashNameUnrecorded(val), "-", "_")
	h.dict.Record(anon, val)
	return anon
}

// HashName returns a deterministic, Kubernetes-valid HMAC-SHA256 digest ("h-" + 32 hex chars,
// 34 chars total <= 63-char Kubernetes DNS/label limit) used consistently for both resource names
// and label values.
func (h *hmacSensitiveDataHasher) HashName(val string) string {
	if val == "" {
		return ""
	}
	anon := h.hashNameUnrecorded(val)
	h.dict.Record(anon, val)
	return anon
}

// ShouldHashLabelKey returns true when --hash-label-keys is enabled (for any non-allowlisted,
// non-system key) or when --strict-anonymization is enabled (for any custom key outside
// kubernetes.io/ and kueue.x-k8s.io/ that is not a built-in system key or allowlisted).
func (h *hmacSensitiveDataHasher) ShouldHashLabelKey(key string) bool {
	if (!h.hashLabelKeys && !h.strictAnonymization) || key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if isBuiltInPlainKeyLower(lowerKey) {
		return false
	}
	if h.matchesUserAllowPlainLabel(lowerKey) {
		return false
	}
	if !h.hashLabelKeys && h.strictAnonymization && isStandardK8sOrKueueKeyLower(lowerKey) {
		return false
	}
	return true
}

// HashLabelKey returns a deterministic, domain-separated, Kubernetes-valid HMAC-SHA256 label key
// ("k-" + 32 hex chars, 34 chars total <= 63-char Kubernetes label name limit) when key is not on
// the allowlist and --hash-label-keys is enabled, preserving exact case distinction across keys
// and recording the mapping in the deanonymization dictionary.
func (h *hmacSensitiveDataHasher) HashLabelKey(key string) string {
	if !h.ShouldHashLabelKey(key) {
		return key
	}
	sum := h.hmacSum("label-key:" + key)
	anon := "k-" + hex.EncodeToString(sum[:16])
	h.dict.Record(anon, key)
	return anon
}

func isLowerHex8(s string) bool {
	if len(s) != 8 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// HashPodSetName returns a short, deterministic, Kubernetes DNS-valid salted digest ("r-" + 8 hex
// chars, 10 chars total) for user-chosen PodSet / ReplicatedJob / Ray worker-group names so child
// JobSet pod names (<jobset-34>-<rj-10>-<idx>-<pod>-<5char>) stay well within the 63-char DNS label
// limit. Fixed controller role names ("main", "head", "leader", "worker", "submitter", "default")
// are preserved verbatim. Kueue PodGroup 8-char hex role-hashes are exempted strictly at PodGroup
// call sites so user-chosen 8-char hex JobSet/Ray names are still hashed.
func (h *hmacSensitiveDataHasher) HashPodSetName(val string) string {
	if val == "" || fixedPodSetNames[strings.ToLower(val)] {
		return val
	}
	sum := h.hmacSum("podset:" + val)
	var buf [10]byte
	buf[0] = 'r'
	buf[1] = '-'
	hex.Encode(buf[2:], sum[:4])
	anon := string(buf[:])
	h.dict.Record(anon, val)
	return anon
}

// HashNameForKind hashes name according to kind: workloads/pods/jobs/jobsets/etc. are always
// hashed; ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, and
// non-system Namespaces are hashed when full anonymization is enabled.
func (h *hmacSensitiveDataHasher) HashNameForKind(kind, name string) string {
	if name == "" {
		return ""
	}
	lowerKind := strings.ToLower(strings.TrimSpace(kind))
	if h.fullAnonymization {
		switch lowerKind {
		case "namespace":
			if IsPreservedSystemNamespace(name) {
				return name
			}
			return h.HashName(name)
		case "clusterqueue", "cohort", "localqueue", "resourceflavor", "node", "topology":
			return h.HashName(name)
		}
	}
	if h.strictAnonymization {
		switch lowerKind {
		case "workloadpriorityclass", "runtimeclass":
			return h.HashName(name)
		case "priorityclass":
			if isBuiltInSystemPriorityClass(name) {
				return name
			}
			return h.HashName(name)
		}
	}
	// Keep Node.metadata.name, Pod.spec.nodeName, Placement, and UnhealthyNodes consistent
	// whenever kubernetes.io/hostname is hashed (via --full-anonymization, --hash-all-labels
	// without allowlisting kubernetes.io/hostname, or --extra-hash-labels kubernetes.io/hostname).
	if lowerKind == "node" && h.shouldHashLabelLower("kubernetes.io/hostname") {
		return h.HashName(name)
	}
	if nonHashedKinds[lowerKind] {
		return name
	}
	return h.HashName(name)
}

func (h *hmacSensitiveDataHasher) shouldHashLabelAllowlistLower(lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	// Entity-reference labels (queue-name, local-queue-name, cluster-queue-name, metadata.name)
	// are rewritten according to their entity's anonymization in sanitizeEntityRefLabelValue, while
	// non-entity protected Kueue flags stay plain.
	if protectedLabelKeys[lowerKey] || lowerKey == "kubernetes.io/metadata.name" {
		return false
	}
	// Under --full-anonymization, kubernetes.io/hostname must match the anonymized Node name.
	if lowerKey == "kubernetes.io/hostname" {
		if h.fullAnonymization {
			return true
		}
		return !h.matchesUserAllowPlainLabel(lowerKey)
	}
	// Controller-owned workload/job/podgroup name labels always mirror hashed object names.
	if controllerWorkloadNameLabelKeys[lowerKey] {
		return true
	}
	if isBuiltInPlainLabelLower(lowerKey) || h.matchesUserAllowPlainLabel(lowerKey) {
		return false
	}
	return true
}

func (h *hmacSensitiveDataHasher) shouldHashLabelLower(lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	if h.labelAllowlistMode {
		return h.shouldHashLabelAllowlistLower(lowerKey)
	}
	if h.fullAnonymization && fullAnonymizationHashedLabelKeys[lowerKey] {
		return true
	}
	if infraWorkloadLabelKeys[lowerKey] || h.extraExactLabels[lowerKey] || hashedLabelKeys[lowerKey] {
		return true
	}
	domain, name, hasSlash := strings.Cut(lowerKey, "/")
	if !hasSlash {
		return false
	}
	if hashedLabelKeys[name] {
		return true
	}
	for _, prefix := range h.extraLabelPatterns {
		if domain == prefix || strings.HasSuffix(domain, "."+prefix) {
			return true
		}
	}
	return false
}

func (h *hmacSensitiveDataHasher) ShouldHashLabel(key string) bool {
	if key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	return h.shouldHashLabelLower(lowerKey)
}

func (h *hmacSensitiveDataHasher) ShouldHashWorkloadLabel(key string) bool {
	if key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	if h.labelAllowlistMode {
		return h.shouldHashLabelAllowlistLower(lowerKey)
	}
	if labelKeysHoldingWorkloadNames[lowerKey] || workflowHashedLabelKeys[lowerKey] {
		return true
	}
	return h.shouldHashLabelLower(lowerKey)
}
