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
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const maxDockerStderrTailBytes = 16 * 1024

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

// DockerExecResult captures stdout, a bounded stderr tail, and exit code from a Docker CLI invocation.
type DockerExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// DockerCmdRunner executes local `docker` CLI invocations.
type DockerCmdRunner func(ctx context.Context, timeout time.Duration, streamOutput bool, args ...string) (DockerExecResult, error)

// dockerCmdRunner executes local `docker` CLI invocations (replaceable in tests).
var dockerCmdRunner DockerCmdRunner = defaultDockerCmdRunner

type tailBuffer struct {
	limit     int
	buf       []byte
	truncated bool
}

func newTailBuffer(limit int) *tailBuffer {
	return &tailBuffer{limit: limit}
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if t.limit <= 0 {
		return n, nil
	}
	if len(p) >= t.limit {
		t.buf = append(t.buf[:0], p[len(p)-t.limit:]...)
		t.truncated = true
		return n, nil
	}
	total := len(t.buf) + len(p)
	if total > t.limit {
		drop := total - t.limit
		copy(t.buf, t.buf[drop:])
		t.buf = t.buf[:len(t.buf)-drop]
		t.truncated = true
	}
	t.buf = append(t.buf, p...)
	return n, nil
}

func (t *tailBuffer) String() string {
	if t.truncated {
		return "...[truncated]...\n" + string(t.buf)
	}
	return string(t.buf)
}

func dockerSubcmdLabel(args []string) string {
	if len(args) > 0 && strings.TrimSpace(args[0]) != "" {
		return args[0]
	}
	return "command"
}

func execDockerCommand(ctx context.Context, binary string, timeout time.Duration, streamOutput bool, args ...string) (DockerExecResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	cmd := exec.CommandContext(runCtx, binary, args...)
	var outBuf bytes.Buffer
	errTail := newTailBuffer(maxDockerStderrTailBytes)
	if streamOutput {
		cmd.Stdout = os.Stdout
		cmd.Stderr = io.MultiWriter(os.Stderr, errTail)
	} else {
		cmd.Stdout = &outBuf
		cmd.Stderr = errTail
	}
	err := cmd.Run()
	res := DockerExecResult{
		Stdout: outBuf.String(),
		Stderr: errTail.String(),
	}
	if err == nil {
		return res, nil
	}
	if isExecNotFound(err) {
		return res, err
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
	}
	if runErr := runCtx.Err(); runErr != nil {
		if errors.Is(runErr, context.DeadlineExceeded) && ctx.Err() == nil {
			return res, fmt.Errorf("%s %s timed out after %s: %w", binary, dockerSubcmdLabel(args), timeout, context.DeadlineExceeded)
		}
		return res, fmt.Errorf("%s %s: %w", binary, dockerSubcmdLabel(args), runErr)
	}
	return res, err
}

func defaultDockerCmdRunner(ctx context.Context, timeout time.Duration, streamOutput bool, args ...string) (DockerExecResult, error) {
	return execDockerCommand(ctx, "docker", timeout, streamOutput, args...)
}

func isExecNotFound(err error) bool {
	return errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist)
}

func effectiveDockerRunner(runner DockerCmdRunner) DockerCmdRunner {
	if runner != nil {
		return runner
	}
	return dockerCmdRunner
}

// EnsureDockerAvailable verifies the local Docker CLI is installed and the Docker daemon is reachable.
func EnsureDockerAvailable(ctx context.Context, action string) error {
	return ensureDockerAvailableWithRunner(ctx, dockerCmdRunner, action)
}

func ensureDockerAvailableWithRunner(ctx context.Context, runner DockerCmdRunner, action string) error {
	if strings.TrimSpace(action) == "" {
		action = "use Docker"
	}
	res, err := effectiveDockerRunner(runner)(ctx, 15*time.Second, false, "info")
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
		if res.ExitCode != 0 {
			errMsg := strings.TrimSpace(res.Stderr)
			if errMsg == "" {
				errMsg = "no stderr output"
			}
			return &DockerUnavailableError{
				Message: fmt.Sprintf("Docker daemon is unavailable before attempting to %s (exit %d): %s", action, res.ExitCode, errMsg),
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
	return dockerImageExistsLocallyWithRunner(ctx, dockerCmdRunner, imageRef)
}

func dockerImageExistsLocallyWithRunner(ctx context.Context, runner DockerCmdRunner, imageRef string) (bool, error) {
	res, err := effectiveDockerRunner(runner)(ctx, 15*time.Second, false, "image", "inspect", imageRef)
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
	if res.ExitCode == 0 {
		return false, &DockerUnavailableError{
			Message: fmt.Sprintf("Failed to execute 'docker image inspect %s': %v", imageRef, err),
			Cause:   err,
		}
	}

	errMsg := strings.TrimSpace(res.Stderr)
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
		Message: fmt.Sprintf("Unexpected error from 'docker image inspect %s' (exit %d): %s", imageRef, res.ExitCode, errMsg),
		Cause:   err,
	}
}

// RemoveEphemeralDockerTag performs best-effort removal of an ephemeral localhost:<port>/... Docker tag.
func RemoveEphemeralDockerTag(ctx context.Context, imageRef string) {
	removeEphemeralDockerTagWithRunner(ctx, dockerCmdRunner, imageRef)
}

func removeEphemeralDockerTagWithRunner(ctx context.Context, runner DockerCmdRunner, imageRef string) {
	if strings.TrimSpace(imageRef) == "" {
		return
	}
	_, _ = effectiveDockerRunner(runner)(ctx, 30*time.Second, false, "rmi", imageRef)
}

// RemoveLocalDockerTags performs best-effort removal of temporary local Docker image tags.
func RemoveLocalDockerTags(ctx context.Context, tags []string) {
	removeLocalDockerTagsWithRunner(ctx, dockerCmdRunner, tags)
}

func removeLocalDockerTagsWithRunner(ctx context.Context, runner DockerCmdRunner, tags []string) {
	for _, tag := range tags {
		removeEphemeralDockerTagWithRunner(ctx, runner, tag)
	}
}

// BuildSharedKueueLocalImage builds a shared local Kueue image once after checking Docker availability.
func BuildSharedKueueLocalImage(ctx context.Context, srcDir, localTag, contextDesc string) (string, error) {
	return buildSharedKueueLocalImageWithRunner(ctx, dockerCmdRunner, nil, srcDir, localTag, contextDesc)
}

func buildSharedKueueLocalImageWithRunner(ctx context.Context, runner DockerCmdRunner, out io.Writer, srcDir, localTag, contextDesc string) (string, error) {
	resolvedSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return "", fmt.Errorf("resolve Kueue build directory %q: %w", srcDir, err)
	}
	info, err := os.Stat(resolvedSrc)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("Kueue build directory does not exist: %s", resolvedSrc)
	}
	if err := ensureDockerAvailableWithRunner(ctx, runner, fmt.Sprintf("build Kueue image from %s", resolvedSrc)); err != nil {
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
	chamberPrintf(out, "==> Building shared Kueue image '%s' from '%s'%s...\n", localTag, resolvedSrc, desc)
	res, err := effectiveDockerRunner(runner)(ctx, 900*time.Second, true, args...)
	if err != nil {
		if isExecNotFound(err) {
			return "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to build Kueue from %q.", resolvedSrc),
				Cause:   err,
			}
		}
		detail := strings.TrimSpace(res.Stderr)
		if detail != "" {
			return "", fmt.Errorf("docker build %q failed: %w: %s", localTag, err, detail)
		}
		return "", fmt.Errorf("docker build %q failed: %w", localTag, err)
	}
	return localTag, nil
}
