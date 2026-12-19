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
	"bytes"
	"context"
	"debug/elf"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func elfMachineForGOARCH(goarch string) (elf.Machine, bool) {
	switch strings.ToLower(strings.TrimSpace(goarch)) {
	case "amd64":
		return elf.EM_X86_64, true
	case "arm64":
		return elf.EM_AARCH64, true
	case "386":
		return elf.EM_386, true
	case "ppc64le":
		return elf.EM_PPC64, true
	case "s390x":
		return elf.EM_S390, true
	default:
		return elf.EM_NONE, false
	}
}

// isStaticLinuxELFForArch reports whether path is a statically linked Linux ELF binary
// matching wantGOARCH (no PT_INTERP dynamic linker segment, so it executes inside busybox).
func isStaticLinuxELFForArch(path, wantGOARCH string) (bool, error) {
	wantMachine, ok := elfMachineForGOARCH(wantGOARCH)
	if !ok {
		return false, fmt.Errorf("unsupported target architecture %q", wantGOARCH)
	}
	f, err := elf.Open(path)
	if err != nil {
		return false, nil
	}
	defer f.Close()
	if f.Machine != wantMachine {
		return false, nil
	}
	for _, prog := range f.Progs {
		if prog.Type == elf.PT_INTERP {
			return false, nil
		}
	}
	return true, nil
}

// prepareStaticLinuxBinary returns a statically linked linux/<targetArch> executable path
// (plus an optional cleanup func when a temporary cross-compiled binary was created).
// When currentPath is already a static Linux ELF for targetArch, it is returned directly
// with zero compilation overhead.
func prepareStaticLinuxBinary(
	ctx context.Context,
	label string,
	currentPath string,
	targetArch string,
	moduleDir string,
	pkgSpec string,
	out io.Writer,
) (string, func(), error) {
	if strings.TrimSpace(currentPath) != "" {
		if info, err := os.Stat(currentPath); err == nil && !info.IsDir() {
			if ok, archErr := isStaticLinuxELFForArch(currentPath, targetArch); archErr != nil {
				return "", nil, archErr
			} else if ok {
				return currentPath, func() {}, nil
			}
		}
	}

	if strings.TrimSpace(moduleDir) == "" {
		return "", nil, fmt.Errorf(
			"%s binary %q is not a statically linked linux/%s executable and no Go source directory is available to cross-compile; rebuild with CGO_ENABLED=0 GOOS=linux GOARCH=%s",
			label, currentPath, targetArch, targetArch,
		)
	}
	if _, err := os.Stat(filepath.Join(moduleDir, "go.mod")); err != nil {
		return "", nil, fmt.Errorf(
			"%s binary %q is not a statically linked linux/%s executable and %q has no go.mod; rebuild with CGO_ENABLED=0 GOOS=linux GOARCH=%s",
			label, currentPath, targetArch, moduleDir, targetArch,
		)
	}

	tmpDir, err := os.MkdirTemp("", "kueue-optimizer-incluster-bin-")
	if err != nil {
		return "", nil, fmt.Errorf("create temp dir for static %s build: %w", label, err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	outPath := filepath.Join(tmpDir, label)
	if out != nil {
		fmt.Fprintf(out, "==> Building static linux/%s %s binary for in-cluster execution...\n", targetArch, label)
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkgSpec)
	cmd.Dir = moduleDir
	env := make([]string, 0, len(os.Environ())+4)
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "CGO_ENABLED", "GOOS", "GOARCH", "GOWORK":
			continue
		default:
			env = append(env, kv)
		}
	}
	env = append(env, "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+targetArch, "GOWORK=off")
	cmd.Env = env

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Run(); err != nil {
		cleanup()
		detail := strings.TrimSpace(stderrBuf.String())
		if detail != "" {
			return "", nil, fmt.Errorf("cross-compile static linux/%s %s failed: %w: %s", targetArch, label, err, detail)
		}
		return "", nil, fmt.Errorf("cross-compile static linux/%s %s failed: %w", targetArch, label, err)
	}
	return outPath, cleanup, nil
}
