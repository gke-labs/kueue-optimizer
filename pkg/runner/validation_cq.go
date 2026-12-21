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
		ann["kueue-optimizer.gke.io/stripped-admission-checks"] = mergeStrippedAdmissionChecksAnnotation(
			ann["kueue-optimizer.gke.io/stripped-admission-checks"],
			stripped,
		)
		cq.Annotations = ann
	}
	strippedSet := map[string]bool{}
	for _, s := range stripped {
		strippedSet[s] = true
	}
	return schema.SortedKeys(strippedSet)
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

func mergeStrippedAdmissionChecksAnnotation(existing string, stripped []string) string {
	mergedSet := make(map[string]bool, len(stripped))
	for _, s := range strings.Split(existing, ",") {
		if st := strings.TrimSpace(s); st != "" {
			mergedSet[st] = true
		}
	}
	for _, s := range stripped {
		if st := strings.TrimSpace(s); st != "" {
			mergedSet[st] = true
		}
	}
	return strings.Join(schema.SortedKeys(mergedSet), ",")
}

func filterUnstructuredCQAdmissionChecks(doc *unstructured.Unstructured, cqSpec map[string]any, allowedChecks map[string]bool) {
	rawACS, hasACS := cqSpec["admissionChecksStrategy"]
	if !hasACS {
		return
	}
	acsMap := schema.AsMap(rawACS)
	var stripped []string
	if allowedChecks == nil {
		for _, rawEntry := range schema.AsSlice(acsMap["admissionChecks"]) {
			if name := schema.FormatScalar(schema.AsMap(rawEntry)["name"]); name != "" {
				stripped = append(stripped, name)
			}
		}
		delete(cqSpec, "admissionChecksStrategy")
	} else if acsMap != nil {
		if entries := schema.AsSlice(acsMap["admissionChecks"]); entries != nil {
			var kept []any
			for _, rawEntry := range entries {
				eName := schema.FormatScalar(schema.AsMap(rawEntry)["name"])
				if eName == "" || allowedChecks[eName] {
					kept = append(kept, rawEntry)
				} else {
					stripped = append(stripped, eName)
				}
			}
			if len(kept) > 0 {
				acsMap["admissionChecks"] = kept
				cqSpec["admissionChecksStrategy"] = acsMap
			} else {
				delete(cqSpec, "admissionChecksStrategy")
			}
		}
	}
	if len(stripped) > 0 {
		meta := schema.EnsureMap(doc.Object, "metadata")
		rawAnn := schema.EnsureMap(meta, "annotations")
		prev := schema.FormatScalar(rawAnn["kueue-optimizer.gke.io/stripped-admission-checks"])
		rawAnn["kueue-optimizer.gke.io/stripped-admission-checks"] = mergeStrippedAdmissionChecksAnnotation(prev, stripped)
	}
}

// migrateLegacyCQFlavorFungibility upgrades legacy Kueue v1beta1 flavorFungibility
// enum values (Borrow, Preempt — defaulted server-side in Kueue <= 0.14) to the
// v1beta2 equivalent MayStopSearch, matching upstream Convert_v1beta1_ClusterQueueSpec_To_v1beta2_ClusterQueueSpec.
func migrateLegacyCQFlavorFungibility(cqSpec map[string]any) {
	ff := schema.AsMap(cqSpec["flavorFungibility"])
	if ff == nil {
		return
	}
	for _, field := range []string{"whenCanBorrow", "whenCanPreempt"} {
		switch strings.TrimSpace(schema.FormatScalar(ff[field])) {
		case "Borrow", "Preempt":
			ff[field] = string(kueuev1beta2.MayStopSearch)
		}
	}
	cqSpec["flavorFungibility"] = ff
}

func prepareKueueOrNSDoc(
	obj *unstructured.Unstructured,
	overrideNamespace string,
	overrideQueueingStrategy string,
	overrideCQFairSharingPreemption bool,
	preserveMultiKueue bool,
	allowedAdmissionChecks map[string]bool,
) *unstructured.Unstructured {
	doc := schema.CloneUnstructured(obj)
	if doc == nil {
		return nil
	}
	doc = ensureUnstructuredObject(doc)
	delete(doc.Object, "status")
	cleanUnstructuredMetadata(doc, true)
	// Upgrade legacy Kueue v1beta1 / v1alpha1 API versions from older scrapes to v1beta2.
	if apiVer := doc.GetAPIVersion(); apiVer == "kueue.x-k8s.io/v1beta1" || apiVer == "kueue.x-k8s.io/v1alpha1" {
		doc.SetAPIVersion(kueuev1beta2.SchemeGroupVersion.String())
	}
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
		migrateLegacyCQFlavorFungibility(cqSpec)
		if allowedAdmissionChecks != nil || !preserveMultiKueue {
			filterUnstructuredCQAdmissionChecks(doc, cqSpec, allowedAdmissionChecks)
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
