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
	"crypto/rand"
	"log"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

func effectiveHasher(h SensitiveDataHasher) SensitiveDataHasher {
	if h == nil {
		return NoopHasher{}
	}
	return h
}

// defaultProcessSalt is a 256-bit ephemeral CSPRNG key used as a fail-safe if an uninitialized
// hmacSensitiveDataHasher is ever invoked without an explicit per-Scraper salt.
var defaultProcessSalt = NewRandomHashSalt()

// NewRandomHashSalt generates a fresh 32-byte (256-bit) cryptographically random HMAC key from the OS CSPRNG.
func NewRandomHashSalt() []byte {
	salt := make([]byte, 32)
	if _, err := rand.Read(salt); err != nil {
		panic("crypto/rand.Read failed: " + err.Error())
	}
	return salt
}

// DictionaryEntry maps one anonymized identifier produced by a SensitiveDataHasher back to its original value.
type DictionaryEntry struct {
	Anonymized string
	Original   string
}

type hashDictionary struct {
	mu                  sync.RWMutex
	entries             map[DictionaryEntry]struct{}
	anonToOrig          map[string]string
	ordered             []DictionaryEntry
	warnedInvalidOnce   map[string]bool
	warnedCollisionOnce map[string]bool
}

func newHashDictionary() *hashDictionary {
	return &hashDictionary{
		entries:    make(map[DictionaryEntry]struct{}),
		anonToOrig: make(map[string]string),
	}
}

func isValidDictionaryLineValue(s string) bool {
	return !strings.ContainsAny(s, "\r\n\x00")
}

func sortDictionaryEntries(entries []DictionaryEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Anonymized != entries[j].Anonymized {
			return entries[i].Anonymized < entries[j].Anonymized
		}
		return entries[i].Original < entries[j].Original
	})
}

func (d *hashDictionary) Record(anonymized, original string) {
	if d == nil || anonymized == "" || original == "" || anonymized == original {
		return
	}
	if !isValidDictionaryLineValue(anonymized) || strings.ContainsRune(anonymized, ' ') || !isValidDictionaryLineValue(original) {
		d.mu.Lock()
		if d.warnedInvalidOnce == nil {
			d.warnedInvalidOnce = make(map[string]bool)
		}
		if !d.warnedInvalidOnce[anonymized] {
			d.warnedInvalidOnce[anonymized] = true
			log.Printf("WARN skipping dictionary mapping for %s: original or anonymized value contains newline/control characters", anonymized)
		}
		d.mu.Unlock()
		return
	}
	entry := DictionaryEntry{Anonymized: anonymized, Original: original}
	d.mu.RLock()
	_, exists := d.entries[entry]
	d.mu.RUnlock()
	if exists {
		return
	}
	d.mu.Lock()
	if _, exists := d.entries[entry]; !exists {
		if prevOrig, collision := d.anonToOrig[anonymized]; collision && prevOrig != original {
			if d.warnedCollisionOnce == nil {
				d.warnedCollisionOnce = make(map[string]bool)
			}
			if !d.warnedCollisionOnce[anonymized] {
				d.warnedCollisionOnce[anonymized] = true
				log.Printf("WARN hash dictionary collision detected for token %s", anonymized)
			}
		} else {
			d.anonToOrig[anonymized] = original
		}
		d.entries[entry] = struct{}{}
		d.ordered = append(d.ordered, entry)
	}
	d.mu.Unlock()
}

func (d *hashDictionary) Len() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	n := len(d.ordered)
	d.mu.RUnlock()
	return n
}

func (d *hashDictionary) Snapshot() []DictionaryEntry {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	out := slices.Clone(d.ordered)
	d.mu.RUnlock()
	sortDictionaryEntries(out)
	return out
}

func (d *hashDictionary) NewEntriesSince(cursor int) ([]DictionaryEntry, int) {
	if d == nil {
		return nil, cursor
	}
	d.mu.RLock()
	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(d.ordered) {
		total := len(d.ordered)
		d.mu.RUnlock()
		return nil, total
	}
	delta := slices.Clone(d.ordered[cursor:])
	total := len(d.ordered)
	d.mu.RUnlock()
	sortDictionaryEntries(delta)
	return delta, total
}

// protectedValueSet tracks raw protected infrastructure/tenant names seen when --full-anonymization
// is enabled so arbitrary labels, annotations, selectors, taints, and tolerations that repeat a
// protected Namespace, ClusterQueue, Cohort, LocalQueue, ResourceFlavor, Node, or Topology name
// under an unmapped key are still hashed consistently. Reads are lock-free via copy-on-write
// atomic.Pointer snapshots.
type protectedValueSet struct {
	mu       sync.Mutex
	snapshot atomic.Pointer[map[string]bool]
	gen      atomic.Uint64
}

func newProtectedValueSet() *protectedValueSet {
	p := &protectedValueSet{}
	empty := make(map[string]bool)
	p.snapshot.Store(&empty)
	return p
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSafeProtectedMatchValue(val string) bool {
	if val == "" || IsPreservedSystemNamespace(val) || isAllASCIIDigits(val) || fixedPodSetNames[strings.ToLower(val)] {
		return false
	}
	switch val {
	case "true", "false", "amd64", "arm64", "linux", "windows", "kwok", "Always", "Never", "IfNotPresent":
		return false
	}
	return true
}

func isProtectedValueKind(kind string) bool {
	switch kind {
	case "Namespace", "ClusterQueue", "Cohort", "LocalQueue", "ResourceFlavor", "Node", "Topology",
		"WorkloadPriorityClass", "PriorityClass", "RuntimeClass":
		return true
	}
	return false
}

func (p *protectedValueSet) Register(kind, val string) {
	if p == nil || !isProtectedValueKind(kind) || !isSafeProtectedMatchValue(val) {
		return
	}
	if cur := p.snapshot.Load(); cur != nil && (*cur)[val] {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.snapshot.Load()
	if cur != nil && (*cur)[val] {
		return
	}
	var prevLen int
	if cur != nil {
		prevLen = len(*cur)
	}
	next := make(map[string]bool, prevLen+1)
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	next[val] = true
	p.snapshot.Store(&next)
	p.gen.Add(1)
}

func (p *protectedValueSet) RegisterBatch(kind string, vals []string) {
	if p == nil || len(vals) == 0 || !isProtectedValueKind(kind) {
		return
	}
	cur := p.snapshot.Load()
	hasCandidate := false
	for _, val := range vals {
		if isSafeProtectedMatchValue(val) && (cur == nil || !(*cur)[val]) {
			hasCandidate = true
			break
		}
	}
	if !hasCandidate {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	cur = p.snapshot.Load()
	var toAdd []string
	var seen map[string]struct{}
	for _, val := range vals {
		if !isSafeProtectedMatchValue(val) || (cur != nil && (*cur)[val]) {
			continue
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		if _, dup := seen[val]; dup {
			continue
		}
		seen[val] = struct{}{}
		toAdd = append(toAdd, val)
	}
	if len(toAdd) == 0 {
		return
	}
	var prevLen int
	if cur != nil {
		prevLen = len(*cur)
	}
	next := make(map[string]bool, prevLen+len(toAdd))
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	for _, val := range toAdd {
		next[val] = true
	}
	p.snapshot.Store(&next)
	p.gen.Add(1)
}

func (p *protectedValueSet) Contains(val string) bool {
	if p == nil || val == "" {
		return false
	}
	cur := p.snapshot.Load()
	if cur == nil {
		return false
	}
	return (*cur)[val]
}

func (p *protectedValueSet) Gen() uint64 {
	if p == nil {
		return 0
	}
	return p.gen.Load()
}

type sanitizeErrorState struct {
	mu  sync.Mutex
	err error
}

func (s *sanitizeErrorState) Record(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *sanitizeErrorState) Err() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return err
}
