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

package samplescrape

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var expectedFileNames = []string{
	"infra.json",
	"workflows.json",
	"execution-time.json",
}

// RenderFiles generates the exact JSONL strings for infra.json, workflows.json,
// and execution-time.json along with the sampled WorkloadSpec records.
func RenderFiles() (map[string]string, []WorkloadSpec, error) {
	infraEvents := BuildInfra()
	wfEvents, execEvents, specs, err := BuildWorkloads()
	if err != nil {
		return nil, nil, err
	}
	infraJSONL, err := common.FormatJSONL(infraEvents)
	if err != nil {
		return nil, nil, fmt.Errorf("formatting infra.json: %w", err)
	}
	wfJSONL, err := common.FormatJSONL(wfEvents)
	if err != nil {
		return nil, nil, fmt.Errorf("formatting workflows.json: %w", err)
	}
	execJSONL, err := common.FormatJSONL(execEvents)
	if err != nil {
		return nil, nil, fmt.Errorf("formatting execution-time.json: %w", err)
	}
	files := map[string]string{
		"infra.json":          infraJSONL,
		"workflows.json":      wfJSONL,
		"execution-time.json": execJSONL,
	}
	return files, specs, nil
}

// renderFilesFn defaults to RenderFiles and may be cached in tests to avoid repeating
// the 4,000-workload RNG sampling across subtests.
var renderFilesFn = RenderFiles

// Check verifies that infra.json, workflows.json, and execution-time.json in outputDir
// match the generated output 100% byte-for-byte.
func Check(outputDir string) error {
	files, _, err := renderFilesFn()
	if err != nil {
		return err
	}
	var drifted []string
	for _, fname := range expectedFileNames {
		curPath := filepath.Join(outputDir, fname)
		curBytes, readErr := os.ReadFile(curPath)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				drifted = append(drifted, fmt.Sprintf("%s (missing)", fname))
				continue
			}
			return fmt.Errorf("reading %s: %w", curPath, readErr)
		}
		if !bytes.Equal(curBytes, []byte(files[fname])) {
			drifted = append(drifted, fmt.Sprintf("%s (content mismatch)", fname))
		}
	}
	if len(drifted) > 0 {
		return fmt.Errorf("drift detected in %s: %s", outputDir, strings.Join(drifted, ", "))
	}
	return nil
}

// Generate writes infra.json, workflows.json, and execution-time.json into outputDir
// idempotently and prints summary statistics to out (when non-nil).
func Generate(outputDir string, out io.Writer) error {
	files, specs, err := renderFilesFn()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return fmt.Errorf("creating output directory %s: %w", outputDir, err)
	}
	for _, fname := range expectedFileNames {
		if _, err := common.WriteTextIfChanged(filepath.Join(outputDir, fname), files[fname]); err != nil {
			return err
		}
	}
	if out == nil {
		return nil
	}

	totalPods := 0
	totalTPUS := 0
	for _, r := range specs {
		totalPods += r.Nodes
		totalTPUS += r.Nodes * TPUsPerNode * r.Duration
	}
	offeredPct := 100.0 * float64(totalTPUS) / float64(TotalTPUs*WindowSeconds)
	fmt.Fprintf(
		out,
		"Generated into %s: %d nodes (%d TPUs), %d workloads, %d pods, %s TPU-s (%.4f%% of 6h cluster capacity).\n",
		outputDir, TotalNodes, TotalTPUs, len(specs), totalPods, schema.FormatCommaInt(int64(totalTPUS)), offeredPct,
	)
	for _, pc := range PriorityClasses {
		count := 0
		minN, maxN, sumN := 0, 0, 0
		minD, maxD, sumD := 0, 0, 0
		tpuS := 0
		for _, r := range specs {
			if r.Priority != pc.Name {
				continue
			}
			if count == 0 {
				minN, maxN = r.Nodes, r.Nodes
				minD, maxD = r.Duration, r.Duration
			} else {
				minN = min(minN, r.Nodes)
				maxN = max(maxN, r.Nodes)
				minD = min(minD, r.Duration)
				maxD = max(maxD, r.Duration)
			}
			count++
			sumN += r.Nodes
			sumD += r.Duration
			tpuS += r.Nodes * TPUsPerNode * r.Duration
		}
		avgNodes, avgDurMin, sharePct := 0.0, 0.0, 0.0
		if count > 0 {
			avgNodes = float64(sumN) / float64(count)
			avgDurMin = float64(sumD) / float64(count) / 60.0
		}
		if totalTPUS > 0 {
			sharePct = 100.0 * float64(tpuS) / float64(totalTPUS)
		}
		fmt.Fprintf(
			out,
			"  %-8s (val=%4d): count=%4d, nodes=[%d..%d] (avg=%.2f), dur=[%ds..%ds] (avg=%.1fm), share=%.1f%% TPU-s\n",
			pc.Name, pc.Value, count, minN, maxN, avgNodes,
			minD, maxD, avgDurMin, sharePct,
		)
	}
	for _, ch := range []string{"cohort-alpha", "cohort-beta", "cohort-gamma"} {
		count := 0
		tpuS := 0
		for _, r := range specs {
			if r.Queue.Cohort == ch {
				count++
				tpuS += r.Nodes * TPUsPerNode * r.Duration
			}
		}
		nom := 0
		for _, q := range QueueDefs {
			if q.Cohort == ch {
				nom += q.NominalNodes
			}
		}
		offeredCohortPct := 0.0
		if totalTPUS > 0 {
			offeredCohortPct = 100.0 * float64(tpuS) / float64(totalTPUS)
		}
		fmt.Fprintf(
			out,
			"  %-12s: nominal=%3dn (%.1f%%), count=%4d, offered=%.1f%% TPU-s\n",
			ch, nom, 100.0*float64(nom)/float64(TotalNodes), count, offeredCohortPct,
		)
	}
	return nil
}
