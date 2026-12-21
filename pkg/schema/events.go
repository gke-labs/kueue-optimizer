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
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// FlexStringMap is a string map whose JSON representation accepts string, numeric, boolean,
// and null scalar values, formatting non-strings with FormatScalar (and null as "").
// Non-scalar values (JSON objects or arrays) are rejected during JSON unmarshaling and
// skipped during best-effort map decoding.
type FlexStringMap map[string]string

func isNonScalarMapValue(v any) bool {
	if v == nil {
		return false
	}
	switch v.(type) {
	case map[string]any, map[string]string, []any, []string, []map[string]any:
		return true
	}
	switch reflect.ValueOf(v).Kind() {
	case reflect.Map, reflect.Slice, reflect.Array, reflect.Struct:
		return true
	default:
		return false
	}
}

func formatScalarOnly(v any) string {
	if isNonScalarMapValue(v) {
		return ""
	}
	return FormatScalar(normalizeJSONValue(v))
}

// UnmarshalJSON decodes a JSON object of scalar values into FlexStringMap.
func (m *FlexStringMap) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		*m = nil
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	out := make(FlexStringMap, len(raw))
	for k, v := range raw {
		if isNonScalarMapValue(v) {
			return fmt.Errorf("flex string map key %q: expected scalar value, got %T", k, v)
		}
		out[k] = FormatScalar(normalizeJSONValue(v))
	}
	*m = out
	return nil
}

func decodeFlexStringMap(raw map[string]any) FlexStringMap {
	if raw == nil {
		return nil
	}
	out := make(FlexStringMap, len(raw))
	for k, v := range raw {
		if isNonScalarMapValue(v) {
			continue
		}
		out[k] = FormatScalar(normalizeJSONValue(v))
	}
	return out
}

func decodeStringSlice(v any) []string {
	items := AsSlice(v)
	if items == nil {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// InfraEvent represents a single event stored in infra.json.
// Payload holds the normalized Kubernetes object (or flat scraped Pod record), or nil when
// the raw event omitted payload, set it to null, or supplied a non-object value.
type InfraEvent struct {
	Timestamp   string                     `json:"timestamp"`
	EventType   string                     `json:"eventType"`
	ClusterName string                     `json:"clusterName,omitempty"`
	Payload     *unstructured.Unstructured `json:"payload"`
}

// ScrapedPod decodes Payload into a typed ScrapedPodPayload when Payload has kind "Pod".
// It supports both flat scraper Pod records and legacy/synthetic Pod records carrying
// metadata, top-level labels, or spec fields.
func (e InfraEvent) ScrapedPod() (*ScrapedPodPayload, bool) {
	if e.Payload == nil || e.Payload.Object == nil {
		return nil, false
	}
	if AsString(e.Payload.Object["kind"]) != "Pod" {
		return nil, false
	}
	return decodeScrapedPodPayload(e.Payload.Object), true
}

// ScrapedPodPayload holds a Pod record from infra.json, matching scraper.ScrapedPodPayload
// (with timestamp fields preserved as strings for ParseRFC3339Epoch strictness control) plus
// optional legacy metadata, top-level labels, and spec fields read by replay and scenario analysis.
type ScrapedPodPayload struct {
	APIVersion         string             `json:"apiVersion,omitempty"`
	Kind               string             `json:"kind,omitempty"`
	Name               string             `json:"name,omitempty"`
	Namespace          string             `json:"namespace,omitempty"`
	Placement          string             `json:"placement,omitempty"`
	ResourceRequest    FlexStringMap      `json:"resourceRequest,omitempty"`
	SchedulingTime     string             `json:"schedulingTime,omitempty"`
	FirstNoticeTime    string             `json:"firstNoticeTime,omitempty"`
	DeletionTime       string             `json:"deletionTime,omitempty"`
	WorkloadName       string             `json:"workloadName,omitempty"`
	OwnerKind          string             `json:"ownerKind,omitempty"`
	OwnerName          string             `json:"ownerName,omitempty"`
	PodSetName         string             `json:"podSetName,omitempty"`
	IsTAS              bool               `json:"isTAS,omitempty"`
	MultiKueueOrigin   string             `json:"multiKueueOrigin,omitempty"`
	AggregatedPodCount int32              `json:"aggregatedPodCount,omitempty"`
	Labels             FlexStringMap      `json:"labels,omitempty"`
	Metadata           *metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec               *corev1.PodSpec    `json:"spec,omitempty"`
}

func decodeScrapedPodPayload(raw map[string]any) *ScrapedPodPayload {
	if raw == nil {
		return nil
	}
	out := &ScrapedPodPayload{
		APIVersion:       FormatScalar(raw["apiVersion"]),
		Kind:             FormatScalar(raw["kind"]),
		Name:             FormatScalar(raw["name"]),
		Namespace:        FormatScalar(raw["namespace"]),
		Placement:        FormatScalar(raw["placement"]),
		ResourceRequest:  decodeFlexStringMap(AsMap(raw["resourceRequest"])),
		SchedulingTime:   FormatScalar(raw["schedulingTime"]),
		FirstNoticeTime:  FormatScalar(raw["firstNoticeTime"]),
		DeletionTime:     FormatScalar(raw["deletionTime"]),
		WorkloadName:     FormatScalar(raw["workloadName"]),
		OwnerKind:        FormatScalar(raw["ownerKind"]),
		OwnerName:        FormatScalar(raw["ownerName"]),
		PodSetName:       FormatScalar(raw["podSetName"]),
		MultiKueueOrigin: FormatScalar(raw["multiKueueOrigin"]),
		Labels:           decodeFlexStringMap(AsMap(raw["labels"])),
	}
	out.IsTAS, _ = AsBool(raw["isTAS"])
	if n, ok := asInt64(raw["aggregatedPodCount"]); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
		out.AggregatedPodCount = int32(n)
	}
	if metaRaw := AsMap(raw["metadata"]); metaRaw != nil {
		out.Metadata = decodePodMetadata(metaRaw)
	}
	if specRaw := AsMap(raw["spec"]); specRaw != nil {
		out.Spec = decodePodSpec(specRaw)
	}
	return out
}

func stringMapToAnyMap(m map[string]string) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func decodeOwnerReferencesFallback(v any) []metav1.OwnerReference {
	items := SliceOfMaps(v)
	if len(items) == 0 {
		return nil
	}
	out := make([]metav1.OwnerReference, 0, len(items))
	for _, rm := range items {
		if ref, err := MapToTyped[metav1.OwnerReference](rm); err == nil && ref != nil {
			out = append(out, *ref)
			continue
		}
		ref := metav1.OwnerReference{
			APIVersion: formatScalarOnly(rm["apiVersion"]),
			Kind:       formatScalarOnly(rm["kind"]),
			Name:       formatScalarOnly(rm["name"]),
			UID:        types.UID(formatScalarOnly(rm["uid"])),
		}
		if b, ok := AsBool(rm["controller"]); ok {
			v := b
			ref.Controller = &v
		}
		if b, ok := AsBool(rm["blockOwnerDeletion"]); ok {
			v := b
			ref.BlockOwnerDeletion = &v
		}
		if ref.APIVersion != "" || ref.Kind != "" || ref.Name != "" || ref.UID != "" {
			out = append(out, ref)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func decodePodMetadata(metaRaw map[string]any) *metav1.ObjectMeta {
	var labels, annotations map[string]string
	metaCopy := maps.Clone(metaRaw)
	if lm := AsMap(metaRaw["labels"]); lm != nil {
		labels = map[string]string(decodeFlexStringMap(lm))
		metaCopy["labels"] = stringMapToAnyMap(labels)
	}
	if am := AsMap(metaRaw["annotations"]); am != nil {
		annotations = map[string]string(decodeFlexStringMap(am))
		metaCopy["annotations"] = stringMapToAnyMap(annotations)
	}
	if metaObj, err := MapToTyped[metav1.ObjectMeta](metaCopy); err == nil && metaObj != nil {
		return metaObj
	}
	return &metav1.ObjectMeta{
		Name:            formatScalarOnly(metaRaw["name"]),
		Namespace:       formatScalarOnly(metaRaw["namespace"]),
		Labels:          labels,
		Annotations:     annotations,
		OwnerReferences: decodeOwnerReferencesFallback(metaRaw["ownerReferences"]),
	}
}

func parseResourceListFromMap(raw map[string]any) corev1.ResourceList {
	if len(raw) == 0 {
		return nil
	}
	var out corev1.ResourceList
	for k, v := range raw {
		s := strings.TrimSpace(formatScalarOnly(v))
		if s == "" {
			continue
		}
		qty, err := resource.ParseQuantity(s)
		if err != nil {
			continue
		}
		if out == nil {
			out = make(corev1.ResourceList, len(raw))
		}
		out[corev1.ResourceName(k)] = qty
	}
	return out
}

func decodePodResourceRequirementsFallback(raw map[string]any) *corev1.ResourceRequirements {
	if len(raw) == 0 {
		return nil
	}
	reqs := parseResourceListFromMap(AsMap(raw["requests"]))
	lims := parseResourceListFromMap(AsMap(raw["limits"]))
	if len(reqs) == 0 && len(lims) == 0 {
		return nil
	}
	return &corev1.ResourceRequirements{
		Requests: reqs,
		Limits:   lims,
	}
}

func decodeContainersFallback(v any) []corev1.Container {
	items := SliceOfMaps(v)
	if len(items) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(items))
	for _, cm := range items {
		if c, err := MapToTyped[corev1.Container](cm); err == nil && c != nil {
			out = append(out, *c)
			continue
		}
		c := corev1.Container{
			Name: formatScalarOnly(cm["name"]),
		}
		if rp := formatScalarOnly(cm["restartPolicy"]); rp != "" {
			policy := corev1.ContainerRestartPolicy(rp)
			c.RestartPolicy = &policy
		}
		if resMap := AsMap(cm["resources"]); resMap != nil {
			c.Resources.Requests = parseResourceListFromMap(AsMap(resMap["requests"]))
			c.Resources.Limits = parseResourceListFromMap(AsMap(resMap["limits"]))
		}
		out = append(out, c)
	}
	return out
}

func decodePodSpec(specRaw map[string]any) *corev1.PodSpec {
	if specObj, err := MapToTyped[corev1.PodSpec](specRaw); err == nil && specObj != nil {
		return specObj
	}
	return &corev1.PodSpec{
		NodeName:       formatScalarOnly(specRaw["nodeName"]),
		InitContainers: decodeContainersFallback(specRaw["initContainers"]),
		Containers:     decodeContainersFallback(specRaw["containers"]),
		Overhead:       parseResourceListFromMap(AsMap(specRaw["overhead"])),
		Resources:      decodePodResourceRequirementsFallback(AsMap(specRaw["resources"])),
	}
}

// WorkflowEvent represents a single event stored in workflows.json.
type WorkflowEvent struct {
	Timestamp     string          `json:"timestamp"`
	EventType     string          `json:"eventType"`
	ClusterName   string          `json:"clusterName,omitempty"`
	WorkloadState string          `json:"workloadState,omitempty"`
	Payload       WorkflowPayload `json:"payload"`
	// HasPayload reports whether the decoded raw record contained a JSON object under "payload",
	// distinguishing missing/null/non-object payloads from an empty "{}" object.
	HasPayload bool `json:"-"`
}

// WorkflowPayload holds a recorded workflow event payload, matching scraper.WorkflowPayload
// with CreationTime kept as a string for ParseRFC3339Epoch strictness control.
type WorkflowPayload struct {
	ObjectKind            string                     `json:"objectKind"`
	Name                  string                     `json:"name"`
	Namespace             string                     `json:"namespace"`
	CreationTime          string                     `json:"creationTime,omitempty"`
	LocalQueueName        string                     `json:"localQueueName,omitempty"`
	WorkloadName          string                     `json:"workloadName,omitempty"`
	PrebuiltWorkloadName  string                     `json:"prebuiltWorkloadName,omitempty"`
	ManagedBy             string                     `json:"managedBy,omitempty"`
	AssignedClusterName   string                     `json:"assignedClusterName,omitempty"`
	NominatedClusterNames []string                   `json:"nominatedClusterNames,omitempty"`
	MultiKueueOrigin      string                     `json:"multiKueueOrigin,omitempty"`
	MultiKueueOriginUID   string                     `json:"multiKueueOriginUID,omitempty"`
	Replicas              *int32                     `json:"replicas,omitempty"`
	ReadyReplicas         *int32                     `json:"readyReplicas,omitempty"`
	Paused                *bool                      `json:"paused,omitempty"`
	TemplateHash          string                     `json:"templateHash,omitempty"`
	UpdateTypes           []string                   `json:"updateTypes,omitempty"`
	Object                *unstructured.Unstructured `json:"object,omitempty"`
	// HasInvalidObject reports whether the decoded payload supplied a non-null, non-object
	// value under "object", letting validators distinguish omitted/null from malformed objects.
	HasInvalidObject bool `json:"-"`
}

// DecodeInfraEvent converts a raw normalized event map (as returned by loadJSONLEvents)
// into a typed InfraEvent.
func DecodeInfraEvent(raw map[string]any) InfraEvent {
	if raw == nil {
		return InfraEvent{}
	}
	ev := InfraEvent{
		Timestamp:   FormatScalar(raw["timestamp"]),
		EventType:   FormatScalar(raw["eventType"]),
		ClusterName: FormatScalar(raw["clusterName"]),
	}
	if pl := AsMap(raw["payload"]); pl != nil {
		if ev.ClusterName == "" {
			ev.ClusterName = FormatScalar(pl["clusterName"])
		}
		ev.Payload = &unstructured.Unstructured{Object: pl}
	}
	return ev
}

func decodeWorkflowEvent(raw map[string]any) WorkflowEvent {
	if raw == nil {
		return WorkflowEvent{}
	}
	ev := WorkflowEvent{
		Timestamp:     FormatScalar(raw["timestamp"]),
		EventType:     FormatScalar(raw["eventType"]),
		ClusterName:   FormatScalar(raw["clusterName"]),
		WorkloadState: FormatScalar(raw["workloadState"]),
	}
	pl := AsMap(raw["payload"])
	if pl == nil {
		return ev
	}
	if ev.ClusterName == "" {
		ev.ClusterName = FormatScalar(pl["clusterName"])
	}
	ev.HasPayload = true
	wp := WorkflowPayload{
		ObjectKind:            FormatScalar(pl["objectKind"]),
		Name:                  FormatScalar(pl["name"]),
		Namespace:             FormatScalar(pl["namespace"]),
		CreationTime:          FormatScalar(pl["creationTime"]),
		LocalQueueName:        FormatScalar(pl["localQueueName"]),
		WorkloadName:          FormatScalar(pl["workloadName"]),
		PrebuiltWorkloadName:  FormatScalar(pl["prebuiltWorkloadName"]),
		ManagedBy:             FormatScalar(pl["managedBy"]),
		AssignedClusterName:   FormatScalar(pl["assignedClusterName"]),
		NominatedClusterNames: decodeStringSlice(pl["nominatedClusterNames"]),
		MultiKueueOrigin:      FormatScalar(pl["multiKueueOrigin"]),
		MultiKueueOriginUID:   FormatScalar(pl["multiKueueOriginUID"]),
		TemplateHash:          FormatScalar(pl["templateHash"]),
		UpdateTypes:           decodeStringSlice(pl["updateTypes"]),
	}
	if n, ok := ParseInt(pl["replicas"]); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
		v := int32(n)
		wp.Replicas = &v
	}
	if n, ok := ParseInt(pl["readyReplicas"]); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
		v := int32(n)
		wp.ReadyReplicas = &v
	}
	if b, ok := AsBool(pl["paused"]); ok {
		v := b
		wp.Paused = &v
	}
	if rawObj, hasObj := pl["object"]; hasObj && rawObj != nil {
		if om := AsMap(rawObj); om != nil {
			wp.Object = &unstructured.Unstructured{Object: om}
		} else {
			wp.HasInvalidObject = true
		}
	}
	ev.Payload = wp
	return ev
}

// LoadInfraEvents reads and decodes an infra.json (NDJSON or legacy JSON array) file.
func LoadInfraEvents(path string, missingOK bool) ([]InfraEvent, error) {
	rawEvents, err := loadJSONLEvents(path, missingOK)
	if err != nil {
		return nil, err
	}
	out := make([]InfraEvent, len(rawEvents))
	for i, raw := range rawEvents {
		out[i] = DecodeInfraEvent(raw)
	}
	return out, nil
}

// LoadWorkflowEvents reads and decodes a workflows.json (NDJSON or legacy JSON array) file.
func LoadWorkflowEvents(path string, missingOK bool) ([]WorkflowEvent, error) {
	rawEvents, err := loadJSONLEvents(path, missingOK)
	if err != nil {
		return nil, err
	}
	out := make([]WorkflowEvent, len(rawEvents))
	for i, raw := range rawEvents {
		out[i] = decodeWorkflowEvent(raw)
	}
	return out, nil
}
