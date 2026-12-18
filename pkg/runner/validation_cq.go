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
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// FilterCQAdmissionChecks strips disallowed AdmissionChecks from a ClusterQueue in place
// and returns the sorted stripped check names. Passing nil allowedChecks strips every AdmissionCheck.
func FilterCQAdmissionChecks(cq *kueuev1beta2.ClusterQueue, allowedChecks map[string]bool) []string {
	if cq == nil || cq.Spec.AdmissionChecksStrategy == nil {
		return nil
	}
	var stripped []string
	if allowedChecks == nil {
		for _, entry := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
			if name := string(entry.Name); name != "" {
				stripped = append(stripped, name)
			}
		}
		cq.Spec.AdmissionChecksStrategy = nil
	} else if cq.Spec.AdmissionChecksStrategy.AdmissionChecks != nil {
		var kept []kueuev1beta2.AdmissionCheckStrategyRule
		for _, entry := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
			eName := string(entry.Name)
			if eName == "" || allowedChecks[eName] {
				kept = append(kept, entry)
			} else {
				stripped = append(stripped, eName)
			}
		}
		if len(kept) > 0 {
			cq.Spec.AdmissionChecksStrategy.AdmissionChecks = kept
		} else {
			cq.Spec.AdmissionChecksStrategy = nil
		}
	}
	if len(stripped) > 0 {
		ann := copyStringMap(cq.Annotations)
		mergedSet := map[string]bool{}
		for _, s := range strings.Split(ann["kueue-optimizer.gke.io/stripped-admission-checks"], ",") {
			if st := strings.TrimSpace(s); st != "" {
				mergedSet[st] = true
			}
		}
		for _, s := range stripped {
			mergedSet[s] = true
		}
		ann["kueue-optimizer.gke.io/stripped-admission-checks"] = strings.Join(sortedMapKeys(mergedSet), ",")
		cq.Annotations = ann
	}
	strippedSet := map[string]bool{}
	for _, s := range stripped {
		strippedSet[s] = true
	}
	return sortedMapKeys(strippedSet)
}

// AttachCQAdmissionChecks merges extension AdmissionCheck attach rules into a ClusterQueue's
// spec.admissionChecksStrategy and returns the newly attached check names.
func AttachCQAdmissionChecks(cq *kueuev1beta2.ClusterQueue, rules []chamber.AdmissionCheckAttachRule) []string {
	if len(rules) == 0 || cq == nil {
		return nil
	}
	cqName := strings.TrimSpace(cq.Name)

	_, allFlvs := extractCQResourceGroupFlavors(cq)
	cqFlavors := make(map[string]bool, len(allFlvs))
	for _, fn := range allFlvs {
		cqFlavors[fn] = true
	}

	type applicableRule struct {
		name    string
		flavors []kueuev1beta2.ResourceFlavorReference
	}
	var applicable []applicableRule
	for _, rule := range rules {
		if len(rule.ClusterQueues) > 0 && !slices.Contains(rule.ClusterQueues, cqName) {
			continue
		}
		var matchedFlavors []kueuev1beta2.ResourceFlavorReference
		if len(rule.OnFlavors) > 0 {
			for _, f := range rule.OnFlavors {
				if cqFlavors[f] {
					matchedFlavors = append(matchedFlavors, kueuev1beta2.ResourceFlavorReference(f))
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

	if cq.Spec.AdmissionChecksStrategy == nil {
		cq.Spec.AdmissionChecksStrategy = &kueuev1beta2.AdmissionChecksStrategy{}
	}
	entries := cq.Spec.AdmissionChecksStrategy.AdmissionChecks
	seenNames := make(map[string]bool, len(entries))
	for _, e := range entries {
		if n := string(e.Name); n != "" {
			seenNames[n] = true
		}
	}

	var attached []string
	for _, app := range applicable {
		if seenNames[app.name] {
			continue
		}
		entries = append(entries, kueuev1beta2.AdmissionCheckStrategyRule{
			Name:      kueuev1beta2.AdmissionCheckReference(app.name),
			OnFlavors: app.flavors,
		})
		seenNames[app.name] = true
		attached = append(attached, app.name)
	}
	cq.Spec.AdmissionChecksStrategy.AdmissionChecks = entries
	return attached
}

// migrateLegacyCQAdmissionChecks folds legacy spec.admissionChecks and singular
// spec.admissionCheckStrategy into v1beta2 spec.admissionChecksStrategy so typed
// decoding into kueuev1beta2.ClusterQueue retains all configured checks.
func migrateLegacyCQAdmissionChecks(cqSpec map[string]any) {
	legacyAC := schema.AsSlice(cqSpec["admissionChecks"])
	delete(cqSpec, "admissionChecks")
	aliasACS := schema.AsMap(cqSpec["admissionCheckStrategy"])
	delete(cqSpec, "admissionCheckStrategy")
	if len(legacyAC) == 0 && aliasACS == nil {
		return
	}
	acs := schema.AsMap(cqSpec["admissionChecksStrategy"])
	entries := schema.AsSlice(acs["admissionChecks"])
	seenNames := map[string]bool{}
	for _, e := range entries {
		if n := schema.FormatScalar(schema.AsMap(e)["name"]); n != "" {
			seenNames[n] = true
		}
	}
	for _, e := range schema.AsSlice(aliasACS["admissionChecks"]) {
		n := schema.FormatScalar(schema.AsMap(e)["name"])
		if n != "" && seenNames[n] {
			continue
		}
		entries = append(entries, e)
		if n != "" {
			seenNames[n] = true
		}
	}
	for _, rawName := range legacyAC {
		acN := strings.TrimSpace(schema.FormatScalar(rawName))
		if acN != "" && !seenNames[acN] {
			entries = append(entries, map[string]any{"name": acN})
			seenNames[acN] = true
		}
	}
	if len(entries) > 0 {
		if acs == nil {
			acs = schema.EnsureMap(cqSpec, "admissionChecksStrategy")
		}
		acs["admissionChecks"] = entries
		cqSpec["admissionChecksStrategy"] = acs
	}
}

func prepareKueueOrNSDoc(
	obj *unstructured.Unstructured,
	overrideNamespace string,
	overrideQueueingStrategy string,
	overrideCQFairSharingPreemption bool,
	preserveMultiKueue bool,
	allowedAdmissionChecks map[string]bool,
) *unstructured.Unstructured {
	doc := copyUnstructured(obj)
	if doc == nil {
		return nil
	}
	doc = ensureUnstructuredObject(doc)
	delete(doc.Object, "status")
	cleanUnstructuredMetadata(doc, true)
	kind := doc.GetKind()
	if overrideNamespace != "" && kind == "LocalQueue" {
		doc.SetNamespace(overrideNamespace)
	}
	switch kind {
	case "Namespace":
		delete(doc.Object, "spec")
	case "Cohort":
		if spec := schema.AsMap(doc.Object["spec"]); spec != nil {
			if legacyParent := strings.TrimSpace(schema.FormatScalar(spec["parent"])); legacyParent != "" &&
				strings.TrimSpace(schema.FormatScalar(spec["parentName"])) == "" {
				spec["parentName"] = legacyParent
			}
			delete(spec, "parent")
			doc.Object["spec"] = spec
		}
	case "ClusterQueue":
		cqSpec := schema.EnsureMap(doc.Object, "spec")
		if legacyCohort := strings.TrimSpace(schema.FormatScalar(cqSpec["cohort"])); legacyCohort != "" &&
			strings.TrimSpace(schema.FormatScalar(cqSpec["cohortName"])) == "" {
			cqSpec["cohortName"] = legacyCohort
		}
		delete(cqSpec, "cohort")
		migrateLegacyCQAdmissionChecks(cqSpec)
		if allowedAdmissionChecks != nil || !preserveMultiKueue {
			if rawACS, hasACS := cqSpec["admissionChecksStrategy"]; hasACS {
				acsMap := schema.AsMap(rawACS)
				if allowedAdmissionChecks == nil && acsMap == nil {
					delete(cqSpec, "admissionChecksStrategy")
				} else if acsMap != nil {
					if acsTyped, err := schema.MapToTyped[kueuev1beta2.AdmissionChecksStrategy](acsMap); err == nil && acsTyped != nil {
						rawEntries := schema.AsSlice(acsMap["admissionChecks"])
						if rawEntries == nil {
							acsTyped.AdmissionChecks = nil
						} else if len(acsTyped.AdmissionChecks) == 0 {
							acsTyped.AdmissionChecks = []kueuev1beta2.AdmissionCheckStrategyRule{}
						}
						meta := schema.EnsureMap(doc.Object, "metadata")
						rawAnn := schema.AsMap(meta["annotations"])
						var existingAnn map[string]string
						if prev := strings.TrimSpace(schema.FormatScalar(rawAnn["kueue-optimizer.gke.io/stripped-admission-checks"])); prev != "" {
							existingAnn = map[string]string{"kueue-optimizer.gke.io/stripped-admission-checks": prev}
						}
						tmpCQ := &kueuev1beta2.ClusterQueue{
							ObjectMeta: metav1.ObjectMeta{Annotations: existingAnn},
							Spec:       kueuev1beta2.ClusterQueueSpec{AdmissionChecksStrategy: acsTyped},
						}
						stripped := FilterCQAdmissionChecks(tmpCQ, allowedAdmissionChecks)
						if tmpCQ.Spec.AdmissionChecksStrategy == nil {
							delete(cqSpec, "admissionChecksStrategy")
						} else if len(stripped) > 0 {
							if outU, uErr := schema.ToUnstructured(&kueuev1beta2.ClusterQueue{
								Spec: kueuev1beta2.ClusterQueueSpec{AdmissionChecksStrategy: tmpCQ.Spec.AdmissionChecksStrategy},
							}); uErr == nil && outU != nil {
								if outACS, ok, _ := unstructured.NestedFieldNoCopy(outU.Object, "spec", "admissionChecksStrategy"); ok {
									cqSpec["admissionChecksStrategy"] = outACS
								}
							}
						}
						if len(stripped) > 0 {
							if rawAnn == nil {
								rawAnn = schema.EnsureMap(meta, "annotations")
							}
							rawAnn["kueue-optimizer.gke.io/stripped-admission-checks"] = tmpCQ.Annotations["kueue-optimizer.gke.io/stripped-admission-checks"]
							meta["annotations"] = rawAnn
						}
					}
				}
			}
		}
		if overrideQueueingStrategy != "" {
			cqSpec["queueingStrategy"] = overrideQueueingStrategy
		}
		if overrideCQFairSharingPreemption {
			fsSpec := schema.EnsureMap(cqSpec, "fairSharing")
			if fsSpec["weight"] == nil {
				fsSpec["weight"] = int64(1)
			}
			preSpec := schema.EnsureMap(cqSpec, "preemption")
			wCQ := schema.FormatScalar(preSpec["withinClusterQueue"])
			if wCQ == "" || wCQ == "Never" {
				preSpec["withinClusterQueue"] = "LowerPriority"
			}
			rCoh := schema.FormatScalar(preSpec["reclaimWithinCohort"])
			if rCoh == "" || rCoh == "Never" {
				preSpec["reclaimWithinCohort"] = "Any"
			}
			delete(preSpec, "borrowWithinCohort")
		}
	}
	return doc
}
