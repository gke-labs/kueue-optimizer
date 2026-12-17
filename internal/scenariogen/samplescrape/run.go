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
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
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

// Check verifies that infra.json, workflows.json, and execution-time.json in outputDir
// match the generated output 100% byte-for-byte.
func Check(outputDir string) error {
	files, _, err := RenderFiles()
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
		return fmt.Errorf("DRIFT DETECTED in %s: %s", outputDir, strings.Join(drifted, ", "))
	}
	return nil
}

// Generate writes infra.json, workflows.json, and execution-time.json into outputDir
// idempotently and prints summary statistics to out (when non-nil).
func Generate(outputDir string, out io.Writer) error {
	files, specs, err := RenderFiles()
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
		outputDir, TotalNodes, TotalTPUs, len(specs), totalPods, formatWithCommas(totalTPUS), offeredPct,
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
		fmt.Fprintf(
			out,
			"  %-8s (val=%4d): count=%4d, nodes=[%d..%d] (avg=%.2f), dur=[%ds..%ds] (avg=%.1fm), share=%.1f%% TPU-s\n",
			pc.Name, pc.Value, count, minN, maxN, float64(sumN)/float64(count),
			minD, maxD, float64(sumD)/float64(count)/60.0, 100.0*float64(tpuS)/float64(totalTPUS),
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
		fmt.Fprintf(
			out,
			"  %-12s: nominal=%3dn (%.1f%%), count=%4d, offered=%.1f%% TPU-s\n",
			ch, nom, 100.0*float64(nom)/float64(TotalNodes), count, 100.0*float64(tpuS)/float64(totalTPUS),
		)
	}
	return nil
}

func formatWithCommas(n int) string {
	s := strconv.Itoa(n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		b.WriteString(s[:rem])
		if len(s) > rem {
			b.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		if i > rem {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}
