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

package runner

import (
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

// FilterCQAdmissionChecks strips disallowed AdmissionChecks from a ClusterQueue doc in place
// and returns the sorted stripped check names. Passing nil allowedChecks strips every AdmissionCheck.
func FilterCQAdmissionChecks(cqDoc map[string]any, allowedChecks map[string]bool) []string {
	cqSpec := asMap(cqDoc["spec"])
	if cqSpec == nil {
		return nil
	}
	var stripped []string
	if allowedChecks == nil {
		if rawAC, ok := cqSpec["admissionChecks"]; ok {
			delete(cqSpec, "admissionChecks")
			for _, x := range asSlice(rawAC) {
				if s := asString(x); s != "" {
					stripped = append(stripped, s)
				}
			}
		}
		for _, acsKey := range []string{"admissionChecksStrategy", "admissionCheckStrategy"} {
			if rawACS, ok := cqSpec[acsKey]; ok {
				delete(cqSpec, acsKey)
				if acsMap := asMap(rawACS); acsMap != nil {
					for _, entry := range asSlice(acsMap["admissionChecks"]) {
						if eMap := asMap(entry); eMap != nil {
							if name := asString(eMap["name"]); name != "" {
								stripped = append(stripped, name)
							}
						}
					}
				}
			}
		}
	} else {
		if rawAC := asSlice(cqSpec["admissionChecks"]); rawAC != nil {
			var kept []any
			for _, x := range rawAC {
				name := asString(x)
				if allowedChecks[name] {
					kept = append(kept, x)
				} else if name != "" {
					stripped = append(stripped, name)
				}
			}
			if len(kept) > 0 {
				cqSpec["admissionChecks"] = kept
			} else {
				delete(cqSpec, "admissionChecks")
			}
		}
		for _, acsKey := range []string{"admissionChecksStrategy", "admissionCheckStrategy"} {
			acsMap := asMap(cqSpec[acsKey])
			if acsMap == nil {
				continue
			}
			entries := asSlice(acsMap["admissionChecks"])
			if entries == nil {
				continue
			}
			var kept []any
			for _, entry := range entries {
				eMap := asMap(entry)
				if eMap != nil && asString(eMap["name"]) != "" {
					eName := asString(eMap["name"])
					if allowedChecks[eName] {
						kept = append(kept, entry)
					} else {
						stripped = append(stripped, eName)
					}
				} else {
					kept = append(kept, entry)
				}
			}
			if len(kept) > 0 {
				acsMap["admissionChecks"] = kept
			} else {
				delete(cqSpec, acsKey)
			}
		}
	}
	if len(stripped) > 0 {
		meta := ensureMap(cqDoc, "metadata")
		ann := copyStringAnyMap(asMap(meta["annotations"]))
		mergedSet := map[string]bool{}
		for _, s := range strings.Split(asString(ann["kueue-optimizer.gke.io/stripped-admission-checks"]), ",") {
			if st := strings.TrimSpace(s); st != "" {
				mergedSet[st] = true
			}
		}
		for _, s := range stripped {
			mergedSet[s] = true
		}
		ann["kueue-optimizer.gke.io/stripped-admission-checks"] = strings.Join(sortedMapKeys(mergedSet), ",")
		meta["annotations"] = ann
	}
	strippedSet := map[string]bool{}
	for _, s := range stripped {
		strippedSet[s] = true
	}
	return sortedMapKeys(strippedSet)
}

// AttachCQAdmissionChecks merges extension AdmissionCheck attach rules into a ClusterQueue's
// spec.admissionChecksStrategy, migrating legacy spec.admissionChecks / admissionCheckStrategy.
func AttachCQAdmissionChecks(cqDoc map[string]any, rules []chamber.AdmissionCheckAttachRule) []string {
	if len(rules) == 0 || cqDoc == nil {
		return nil
	}
	cqName := strings.TrimSpace(asString(asMap(cqDoc["metadata"])["name"]))
	cqSpec := ensureMap(cqDoc, "spec")

	cqFlavors := map[string]bool{}
	for _, rgItem := range asSlice(cqSpec["resourceGroups"]) {
		rg := asMap(rgItem)
		if rg == nil {
			continue
		}
		for _, flvItem := range asSlice(rg["flavors"]) {
			flv := asMap(flvItem)
			if flv != nil {
				if fn := asString(flv["name"]); fn != "" {
					cqFlavors[fn] = true
				}
			}
		}
	}

	type applicableRule struct {
		name    string
		flavors []string
	}
	var applicable []applicableRule
	for _, rule := range rules {
		if len(rule.ClusterQueues) > 0 {
			matchedCQ := false
			for _, candidate := range rule.ClusterQueues {
				if candidate == cqName {
					matchedCQ = true
					break
				}
			}
			if !matchedCQ {
				continue
			}
		}
		var matchedFlavors []string
		if len(rule.OnFlavors) > 0 {
			for _, f := range rule.OnFlavors {
				if cqFlavors[f] {
					matchedFlavors = append(matchedFlavors, f)
				}
			}
			if len(matchedFlavors) == 0 {
				continue
			}
		}
		applicable = append(applicable, applicableRule{name: rule.Name, flavors: matchedFlavors})
	}
	if len(applicable) == 0 {
		return nil
	}

	legacyAC := asSlice(cqSpec["admissionChecks"])
	delete(cqSpec, "admissionChecks")
	aliasACS := asMap(cqSpec["admissionCheckStrategy"])
	delete(cqSpec, "admissionCheckStrategy")

	acs := asMap(cqSpec["admissionChecksStrategy"])
	if acs == nil {
		if aliasACS != nil {
			acs = copyStringAnyMap(aliasACS)
		} else {
			acs = map[string]any{}
		}
		cqSpec["admissionChecksStrategy"] = acs
	}
	entries := asSlice(acs["admissionChecks"])
	if entries == nil {
		entries = []any{}
	}

	seenNames := map[string]bool{}
	for _, e := range entries {
		if eMap := asMap(e); eMap != nil {
			if n := asString(eMap["name"]); n != "" {
				seenNames[n] = true
			}
		}
	}
	for _, rawName := range legacyAC {
		acN := strings.TrimSpace(asString(rawName))
		if acN != "" && !seenNames[acN] {
			entries = append(entries, map[string]any{"name": acN})
			seenNames[acN] = true
		}
	}

	var attached []string
	for _, app := range applicable {
		if seenNames[app.name] {
			continue
		}
		newEntry := map[string]any{"name": app.name}
		if len(app.flavors) > 0 {
			flvSlice := make([]any, len(app.flavors))
			for i, f := range app.flavors {
				flvSlice[i] = f
			}
			newEntry["onFlavors"] = flvSlice
		}
		entries = append(entries, newEntry)
		seenNames[app.name] = true
		attached = append(attached, app.name)
	}
	acs["admissionChecks"] = entries
	return attached
}

func prepareKueueOrNSDoc(
	obj map[string]any,
	overrideNamespace string,
	overrideQueueingStrategy string,
	overrideCQFairSharingPreemption bool,
	preserveMultiKueue bool,
	allowedAdmissionChecks map[string]bool,
) map[string]any {
	doc := deepCopyMap(obj)
	delete(doc, "status")
	meta := cleanMetadata(asMap(doc["metadata"]), true, false)
	kind := asString(doc["kind"])
	if overrideNamespace != "" && kind == "LocalQueue" {
		meta["namespace"] = overrideNamespace
	}
	doc["metadata"] = meta
	if kind == "Namespace" {
		delete(doc, "spec")
	} else if kind == "ClusterQueue" {
		cqSpec := ensureMap(doc, "spec")
		if allowedAdmissionChecks != nil {
			FilterCQAdmissionChecks(doc, allowedAdmissionChecks)
		} else if !preserveMultiKueue {
			FilterCQAdmissionChecks(doc, nil)
		}
		if overrideQueueingStrategy != "" {
			cqSpec["queueingStrategy"] = overrideQueueingStrategy
		}
		if overrideCQFairSharingPreemption {
			fsSpec := ensureMap(cqSpec, "fairSharing")
			if fsSpec["weight"] == nil {
				fsSpec["weight"] = 1
			}
			preSpec := ensureMap(cqSpec, "preemption")
			wCQ := asString(preSpec["withinClusterQueue"])
			if wCQ == "" || wCQ == "Never" {
				preSpec["withinClusterQueue"] = "LowerPriority"
			}
			rCoh := asString(preSpec["reclaimWithinCohort"])
			if rCoh == "" || rCoh == "Never" {
				preSpec["reclaimWithinCohort"] = "Any"
			}
			delete(preSpec, "borrowWithinCohort")
		}
	}
	return doc
}
