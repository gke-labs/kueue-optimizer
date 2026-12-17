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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// PushImageToChamberRegistry tags and pushes a local Docker image into this chamber's in-memory registry.
func (m *ChamberManager) PushImageToChamberRegistry(
	ctx context.Context,
	sourceImage, repo, tag string,
	stageIfNeeded bool,
) (string, string, error) {
	srcRef := strings.TrimSpace(sourceImage)
	if err := EnsureDockerAvailable(ctx, fmt.Sprintf("push local image '%s'", srcRef)); err != nil {
		return "", "", err
	}
	exists, err := DockerImageExistsLocally(ctx, srcRef)
	if err != nil {
		return "", "", err
	}
	if !exists {
		return "", "", fmt.Errorf(
			"local Docker image %q was not found; build or pull it locally before pushing to chamber %q",
			srcRef, m.ChamberNamespace,
		)
	}
	if err := m.ensureRegistryStagedOrConnected(ctx, stageIfNeeded); err != nil {
		return "", "", err
	}

	_, _, parsedQual, err := schema.ParseImageRef(srcRef)
	if err != nil {
		return "", "", err
	}
	var cleanTag string
	switch {
	case strings.TrimSpace(tag) != "":
		cleanTag = sanitizeRegistryTag(tag)
	case parsedQual != "" && !strings.HasPrefix(parsedQual, "sha256:"):
		cleanTag = sanitizeRegistryTag(parsedQual)
	default:
		cleanTag = "adhoc"
	}

	cleanRepo := strings.Trim(strings.TrimSpace(repo), "/")
	if cleanRepo == "" {
		cleanRepo = "kueue"
	}
	targetRef := fmt.Sprintf("localhost:%d/%s:%s", m.RegistryPort, cleanRepo, cleanTag)
	taggedLocal := false
	defer func() {
		if taggedLocal {
			RemoveEphemeralDockerTag(context.Background(), targetRef)
		}
	}()

	if srcRef != targetRef {
		res, tagErr := dockerCmdRunner(ctx, 60*time.Second, false, "tag", srcRef, targetRef)
		if tagErr != nil {
			if isExecNotFound(tagErr) {
				return "", "", &DockerUnavailableError{
					Message: fmt.Sprintf("Docker CLI ('docker') is required to push local image %q to %q.", srcRef, targetRef),
					Cause:   tagErr,
				}
			}
			return "", "", fmt.Errorf("docker tag %q %q failed: %w: %s", srcRef, targetRef, tagErr, strings.TrimSpace(res.stderr))
		}
		taggedLocal = true
	}

	fmt.Printf("==> Pushing '%s' -> per-chamber in-memory registry '%s' (namespace '%s')...\n", srcRef, targetRef, m.ChamberNamespace)
	res, pushErr := dockerCmdRunner(ctx, 300*time.Second, true, "push", targetRef)
	if pushErr != nil {
		if isExecNotFound(pushErr) {
			return "", "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to push local image %q to %q.", srcRef, targetRef),
				Cause:   pushErr,
			}
		}
		return "", "", fmt.Errorf("docker push %q failed: %w: %s", targetRef, pushErr, strings.TrimSpace(res.stderr))
	}

	digest := ""
	if d, dErr := FetchRegistryManifestDigest(ctx, m.registryBaseURL(), cleanRepo, cleanTag); dErr == nil {
		digest = d
	}
	digestNote := ""
	if digest != "" {
		digestNote = " (" + digest + ")"
	}
	fmt.Printf("    Stored in chamber RAM registry: %s%s\n", targetRef, digestNote)
	return targetRef, digest, nil
}

// BuildAndPushKueueImage builds an ad-hoc Kueue image from kueueSrcDir and pushes it into the chamber registry.
func (m *ChamberManager) BuildAndPushKueueImage(
	ctx context.Context,
	kueueSrcDir, tag, dockerfile string,
	buildArgs []string,
	stageIfNeeded bool,
) (string, string, error) {
	srcPath, err := filepath.Abs(kueueSrcDir)
	if err != nil {
		return "", "", fmt.Errorf("resolve Kueue build directory %q: %w", kueueSrcDir, err)
	}
	info, err := os.Stat(srcPath)
	if err != nil || !info.IsDir() {
		return "", "", fmt.Errorf("Kueue build directory does not exist: %s", srcPath)
	}
	if err := EnsureDockerAvailable(ctx, fmt.Sprintf("build Kueue from '%s'", srcPath)); err != nil {
		return "", "", err
	}
	if err := m.ensureRegistryStagedOrConnected(ctx, stageIfNeeded); err != nil {
		return "", "", err
	}

	cleanTag := sanitizeRegistryTag(tag)
	localTag := fmt.Sprintf("localhost:%d/kueue:%s", m.RegistryPort, cleanTag)
	args := []string{"build", "-t", localTag}
	if strings.TrimSpace(dockerfile) != "" {
		args = append(args, "-f", dockerfile)
	} else if dfInfo, sErr := os.Stat(filepath.Join(srcPath, "Dockerfile")); sErr == nil && !dfInfo.IsDir() {
		args = append(args, "-f", filepath.Join(srcPath, "Dockerfile"))
	}
	for _, ba := range buildArgs {
		args = append(args, "--build-arg", ba)
	}
	args = append(args, srcPath)

	fmt.Printf("==> Building ad-hoc Kueue image from '%s' -> '%s'...\n", srcPath, localTag)
	builtLocal := false
	defer func() {
		if builtLocal {
			RemoveEphemeralDockerTag(context.Background(), localTag)
		}
	}()

	res, bErr := dockerCmdRunner(ctx, 900*time.Second, true, args...)
	if bErr != nil {
		if isExecNotFound(bErr) {
			return "", "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to build Kueue from %q.", srcPath),
				Cause:   bErr,
			}
		}
		return "", "", fmt.Errorf("docker build %q failed: %w: %s", localTag, bErr, strings.TrimSpace(res.stderr))
	}
	builtLocal = true
	return m.PushImageToChamberRegistry(ctx, localTag, "kueue", cleanTag, false)
}

func (m *ChamberManager) checkIfImageIsLocal(ctx context.Context, rawImg, regHost string) (bool, error) {
	exists, err := DockerImageExistsLocally(ctx, rawImg)
	if err == nil {
		return exists, nil
	}
	if errors.Is(err, ErrDockerUnavailable) {
		if regHost == "" {
			hubHint := "docker.io/myorg/kueue:v1"
			if strings.ContainsRune(rawImg, '/') {
				hubHint = "docker.io/" + rawImg
			}
			return false, fmt.Errorf(
				"cannot inspect or push local Kueue image %q because Docker is unavailable: %w. "+
					"If this is a remote Docker Hub image, prefix it with 'docker.io/' (for example, %q)",
				rawImg, err, hubHint,
			)
		}
		fmt.Fprintf(os.Stderr, "WARN: Skipping local Docker check for '%s' (%v); treating as a remote or already-pushed registry reference.\n", rawImg, err)
		return false, nil
	}
	return false, err
}

// PrepareAdhocKueueImageBeforeDeploy builds or pushes a local Kueue image into the chamber RAM registry before deploy.
func (m *ChamberManager) PrepareAdhocKueueImageBeforeDeploy(ctx context.Context) error {
	if m.KueueBuildDir != "" && !m.skipKueueBuild {
		targetRef, digest, err := m.BuildAndPushKueueImage(ctx, m.KueueBuildDir, "adhoc", "", nil, true)
		if err != nil {
			return err
		}
		resolved := targetRef
		if digest != "" {
			resolved = targetRef + "@" + digest
		}
		m.mu.Lock()
		m.resolvedKueueImage = resolved
		m.mu.Unlock()
		return nil
	}

	rawImg := strings.TrimSpace(m.KueueImage)
	if rawImg == "" {
		m.mu.Lock()
		m.resolvedKueueImage = ""
		m.mu.Unlock()
		return nil
	}

	regHost, repoPath, qual, err := schema.ParseImageRef(rawImg)
	if err != nil {
		return err
	}
	isLocal, err := m.checkIfImageIsLocal(ctx, rawImg, regHost)
	if err != nil {
		return err
	}
	if isLocal {
		leafRepo := "kueue"
		if repoPath != "" {
			parts := strings.Split(repoPath, "/")
			leafRepo = parts[len(parts)-1]
		}
		targetTag := "adhoc"
		if qual != "" && !strings.HasPrefix(qual, "sha256:") {
			targetTag = qual
		}
		targetRef, digest, err := m.PushImageToChamberRegistry(ctx, rawImg, leafRepo, targetTag, true)
		if err != nil {
			return err
		}
		resolved := targetRef
		if digest != "" {
			resolved = targetRef + "@" + digest
		}
		m.mu.Lock()
		m.resolvedKueueImage = resolved
		m.mu.Unlock()
		return nil
	}

	m.mu.Lock()
	m.resolvedKueueImage = rawImg
	m.mu.Unlock()
	return nil
}

// PrepareExtensionImagesBeforeDeploy stages local Docker images referenced by extensions into the chamber RAM registry.
func (m *ChamberManager) PrepareExtensionImagesBeforeDeploy(ctx context.Context) (map[string]string, error) {
	resolved := map[string]string{}
	if len(m.Extensions) == 0 {
		return resolved, nil
	}
	for _, ext := range m.Extensions {
		for _, doc := range ext.HostDocs {
			if strVal(doc["kind"]) != "Deployment" {
				continue
			}
			depName := strVal(mapVal(doc["metadata"])["name"])
			podSpec := mapVal(mapVal(mapVal(doc["spec"])["template"])["spec"])
			for _, key := range []string{"containers", "initContainers"} {
				for _, rawCtr := range sliceVal(podSpec[key]) {
					ctr := mapVal(rawCtr)
					if ctr == nil {
						continue
					}
					rawImg := strings.TrimSpace(strVal(ctr["image"]))
					if rawImg == "" {
						continue
					}
					if _, done := resolved[rawImg]; done {
						continue
					}
					ctrName := strVal(ctr["name"])
					pullPolicy := strings.TrimSpace(strVal(ctr["imagePullPolicy"]))
					wasOverridden := ext.OverriddenContainers[[2]string{depName, ctrName}]
					regHost, repoPath, qual, err := schema.ParseImageRef(rawImg)
					if err != nil {
						return nil, err
					}
					if regHost != "" && pullPolicy != "Never" && !wasOverridden {
						continue
					}
					isLocal, err := m.checkIfImageIsLocal(ctx, rawImg, regHost)
					if err != nil {
						return nil, err
					}
					if isLocal {
						leafRepo := "ext"
						if repoPath != "" {
							parts := strings.Split(repoPath, "/")
							leafRepo = parts[len(parts)-1]
						} else if ctrName != "" {
							leafRepo = ctrName
						} else if depName != "" {
							leafRepo = depName
						}
						targetTag := "adhoc"
						if qual != "" && !strings.HasPrefix(qual, "sha256:") {
							targetTag = qual
						}
						targetRef, digest, err := m.PushImageToChamberRegistry(ctx, rawImg, leafRepo, targetTag, true)
						if err != nil {
							return nil, err
						}
						if digest != "" {
							resolved[rawImg] = targetRef + "@" + digest
						} else {
							resolved[rawImg] = targetRef
						}
					} else {
						if pullPolicy == "Never" {
							return nil, fmt.Errorf(
								"extension %q Deployment %q container %q specifies image %q with imagePullPolicy=Never, which was not found in local Docker",
								ext.Name, depName, ctrName, rawImg,
							)
						}
						resolved[rawImg] = rawImg
					}
				}
			}
		}
	}
	return resolved, nil
}

// UpdateKueueImage pushes (if local and pushIfLocal) and hot-swaps deployment/kueue-controller-manager.
func (m *ChamberManager) UpdateKueueImage(
	ctx context.Context,
	kueueImage, tag string,
	timeout time.Duration,
	pushIfLocal bool,
) (string, error) {
	rawImg := strings.TrimSpace(kueueImage)
	m.KueueImage = rawImg
	regHost, repoPath, qual, err := schema.ParseImageRef(rawImg)
	if err != nil {
		return "", err
	}

	resolved := rawImg
	if pushIfLocal {
		isLocal, lErr := m.checkIfImageIsLocal(ctx, rawImg, regHost)
		if lErr != nil {
			return "", lErr
		}
		if isLocal {
			leafRepo := "kueue"
			if repoPath != "" {
				parts := strings.Split(repoPath, "/")
				leafRepo = parts[len(parts)-1]
			}
			targetTag := tag
			if strings.TrimSpace(targetTag) == "" {
				if qual != "" && !strings.HasPrefix(qual, "sha256:") {
					targetTag = qual
				} else {
					targetTag = "adhoc"
				}
			}
			targetRef, digest, pErr := m.PushImageToChamberRegistry(ctx, rawImg, leafRepo, targetTag, true)
			if pErr != nil {
				return "", pErr
			}
			if digest != "" {
				resolved = targetRef + "@" + digest
			} else {
				resolved = targetRef
			}
		}
	}

	m.mu.Lock()
	m.resolvedKueueImage = resolved
	m.mu.Unlock()

	host, err := m.EnsureHostClient()
	if err != nil {
		return "", err
	}
	patchBytes, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]any{
						"kueue-optimizer.gke.io/kueue-image-updated-at": fmt.Sprintf("%.6f", float64(time.Now().UnixNano())/1e9),
					},
				},
				"spec": map[string]any{
					"containers": []any{
						map[string]any{
							"name":            "manager",
							"image":           resolved,
							"imagePullPolicy": "Always",
						},
					},
				},
			},
		},
	})
	if err != nil {
		return "", err
	}
	fmt.Printf("==> Updating deployment/kueue-controller-manager in '%s' -> %s\n", m.ChamberNamespace, resolved)
	if _, err := host.PatchDeployment(ctx, m.ChamberNamespace, "kueue-controller-manager", types.StrategicMergePatchType, patchBytes); err != nil {
		return "", err
	}
	if err := m.waitForDeploymentReady(ctx, "kueue-controller-manager", timeout); err != nil {
		return "", err
	}
	return resolved, nil
}
