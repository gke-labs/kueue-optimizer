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

package chamber

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// ErrDockerUnavailable is a sentinel error matched by errors.Is for DockerUnavailableError.
var ErrDockerUnavailable = errors.New("docker unavailable")

// DockerUnavailableError is returned when the local Docker CLI is missing or the daemon is unreachable.
type DockerUnavailableError struct {
	Message string
	Cause   error
}

func (e *DockerUnavailableError) Error() string {
	return e.Message
}

func (e *DockerUnavailableError) Unwrap() error {
	return e.Cause
}

func (e *DockerUnavailableError) Is(target error) bool {
	return target == ErrDockerUnavailable
}

type dockerExecResult struct {
	stdout   string
	stderr   string
	exitCode int
}

// dockerCmdRunner executes local `docker` CLI invocations (replaceable in tests).
var dockerCmdRunner = defaultDockerCmdRunner

func defaultDockerCmdRunner(ctx context.Context, timeout time.Duration, streamOutput bool, args ...string) (dockerExecResult, error) {
	runCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	cmd := exec.CommandContext(runCtx, "docker", args...)
	var outBuf, errBuf bytes.Buffer
	if streamOutput {
		cmd.Stdout = os.Stdout
		cmd.Stderr = &errBuf
	} else {
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
	}
	err := cmd.Run()
	res := dockerExecResult{
		stdout: outBuf.String(),
		stderr: errBuf.String(),
	}
	if err == nil {
		return res, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.exitCode = exitErr.ExitCode()
		return res, err
	}
	return res, err
}

func isExecNotFound(err error) bool {
	return errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist)
}

// EnsureDockerAvailable verifies the local Docker CLI is installed and the Docker daemon is reachable.
func EnsureDockerAvailable(ctx context.Context, action string) error {
	if strings.TrimSpace(action) == "" {
		action = "use Docker"
	}
	res, err := dockerCmdRunner(ctx, 15*time.Second, false, "info")
	if err != nil {
		if isExecNotFound(err) {
			return &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to %s, but 'docker' was not found on PATH.", action),
				Cause:   err,
			}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return &DockerUnavailableError{
				Message: fmt.Sprintf("Timed out verifying Docker daemon availability before attempting to %s.", action),
				Cause:   err,
			}
		}
		if res.exitCode != 0 {
			errMsg := strings.TrimSpace(res.stderr)
			if errMsg == "" {
				errMsg = "no stderr output"
			}
			return &DockerUnavailableError{
				Message: fmt.Sprintf("Docker daemon is unavailable before attempting to %s (exit %d): %s", action, res.exitCode, errMsg),
				Cause:   err,
			}
		}
		return &DockerUnavailableError{
			Message: fmt.Sprintf("Failed to execute 'docker info' before attempting to %s: %v", action, err),
			Cause:   err,
		}
	}
	return nil
}

var (
	dockerDaemonErrorMarkers = []string{
		"cannot connect to the docker daemon",
		"is the docker daemon running",
		"docker daemon",
		"failed to initialize",
		"unable to resolve docker endpoint",
		"failed to connect to the docker api",
		"cannot connect to podman",
		"permission denied",
		"connection refused",
		"connect: no such file or directory",
	}
	dockerNotFoundMarkers = []string{
		"no such image",
		"no such object",
		"image not known",
		"image not found",
		"reference not found",
	}
)

// DockerImageExistsLocally returns true if imageRef exists in the local Docker daemon.
// Returns DockerUnavailableError when Docker CLI is missing or the daemon reports a connectivity/permission/timeout error.
func DockerImageExistsLocally(ctx context.Context, imageRef string) (bool, error) {
	res, err := dockerCmdRunner(ctx, 15*time.Second, false, "image", "inspect", imageRef)
	if err == nil {
		return true, nil
	}
	if isExecNotFound(err) {
		return false, &DockerUnavailableError{
			Message: "Docker CLI ('docker') was not found on PATH.",
			Cause:   err,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return false, &DockerUnavailableError{
			Message: fmt.Sprintf("Timed out inspecting local Docker image %q.", imageRef),
			Cause:   err,
		}
	}
	if res.exitCode == 0 {
		return false, &DockerUnavailableError{
			Message: fmt.Sprintf("Failed to execute 'docker image inspect %s': %v", imageRef, err),
			Cause:   err,
		}
	}

	errMsg := strings.TrimSpace(res.stderr)
	errLower := strings.ToLower(errMsg)
	for _, marker := range dockerDaemonErrorMarkers {
		if strings.Contains(errLower, marker) {
			return false, &DockerUnavailableError{
				Message: fmt.Sprintf("Docker daemon error while inspecting %q: %s", imageRef, errMsg),
				Cause:   err,
			}
		}
	}
	for _, marker := range dockerNotFoundMarkers {
		if strings.Contains(errLower, marker) {
			return false, nil
		}
	}
	if errMsg == "" {
		errMsg = "no stderr output"
	}
	return false, &DockerUnavailableError{
		Message: fmt.Sprintf("Unexpected error from 'docker image inspect %s' (exit %d): %s", imageRef, res.exitCode, errMsg),
		Cause:   err,
	}
}

// RemoveEphemeralDockerTag performs best-effort removal of an ephemeral localhost:<port>/... Docker tag.
func RemoveEphemeralDockerTag(ctx context.Context, imageRef string) {
	if strings.TrimSpace(imageRef) == "" {
		return
	}
	_, _ = dockerCmdRunner(ctx, 30*time.Second, false, "rmi", imageRef)
}

// RemoveLocalDockerTags performs best-effort removal of temporary local Docker image tags.
func RemoveLocalDockerTags(ctx context.Context, tags []string) {
	for _, tag := range tags {
		RemoveEphemeralDockerTag(ctx, tag)
	}
}

// BuildSharedKueueLocalImage builds a shared local Kueue image once after checking Docker availability.
func BuildSharedKueueLocalImage(ctx context.Context, srcDir, localTag, contextDesc string) (string, error) {
	resolvedSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return "", fmt.Errorf("resolve Kueue build directory %q: %w", srcDir, err)
	}
	info, err := os.Stat(resolvedSrc)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("Kueue build directory does not exist: %s", resolvedSrc)
	}
	if err := EnsureDockerAvailable(ctx, fmt.Sprintf("build Kueue image from %s", resolvedSrc)); err != nil {
		return "", err
	}
	args := []string{"build", "-t", localTag}
	dockerfile := filepath.Join(resolvedSrc, "Dockerfile")
	if dfInfo, statErr := os.Stat(dockerfile); statErr == nil && !dfInfo.IsDir() {
		args = append(args, "-f", dockerfile)
	}
	args = append(args, resolvedSrc)
	desc := ""
	if strings.TrimSpace(contextDesc) != "" {
		desc = " " + strings.TrimSpace(contextDesc)
	}
	fmt.Printf("==> Building shared Kueue image '%s' from '%s'%s...\n", localTag, resolvedSrc, desc)
	res, err := dockerCmdRunner(ctx, 900*time.Second, true, args...)
	if err != nil {
		if isExecNotFound(err) {
			return "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to build Kueue from %q.", resolvedSrc),
				Cause:   err,
			}
		}
		detail := strings.TrimSpace(res.stderr)
		if detail != "" {
			return "", fmt.Errorf("docker build %q failed: %w: %s", localTag, err, detail)
		}
		return "", fmt.Errorf("docker build %q failed: %w", localTag, err)
	}
	return localTag, nil
}
