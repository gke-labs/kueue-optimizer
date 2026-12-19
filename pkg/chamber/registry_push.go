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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	runner := m.getDockerRunner()
	if err := ensureDockerAvailableWithRunner(ctx, runner, fmt.Sprintf("push local image '%s'", srcRef)); err != nil {
		return "", "", err
	}
	exists, err := dockerImageExistsLocallyWithRunner(ctx, runner, srcRef)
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
	cleanTag := sanitizeRegistryTag(resolveRegistryTargetTag(tag, parsedQual))

	cleanRepo := strings.Trim(strings.TrimSpace(repo), "/")
	if cleanRepo == "" {
		cleanRepo = "kueue"
	}
	targetRef := fmt.Sprintf("localhost:%d/%s:%s", m.EffectiveRegistryPort(), cleanRepo, cleanTag)
	taggedLocal := false
	defer func() {
		if taggedLocal {
			rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer rmCancel()
			removeEphemeralDockerTagWithRunner(rmCtx, runner, targetRef)
		}
	}()

	if srcRef != targetRef {
		res, tagErr := runner(ctx, 60*time.Second, false, "tag", srcRef, targetRef)
		if tagErr != nil {
			if isExecNotFound(tagErr) {
				return "", "", &DockerUnavailableError{
					Message: fmt.Sprintf("Docker CLI ('docker') is required to push local image %q to %q.", srcRef, targetRef),
					Cause:   tagErr,
				}
			}
			return "", "", fmt.Errorf("docker tag %q %q failed: %w: %s", srcRef, targetRef, tagErr, strings.TrimSpace(res.Stderr))
		}
		taggedLocal = true
	}

	m.printf("==> Pushing '%s' -> per-chamber in-memory registry '%s' (namespace '%s')...\n", srcRef, targetRef, m.ChamberNamespace)
	res, pushErr := runner(ctx, 300*time.Second, true, "push", targetRef)
	if pushErr != nil {
		if isExecNotFound(pushErr) {
			return "", "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to push local image %q to %q.", srcRef, targetRef),
				Cause:   pushErr,
			}
		}
		return "", "", fmt.Errorf("docker push %q failed: %w: %s", targetRef, pushErr, strings.TrimSpace(res.Stderr))
	}

	digest := ""
	if d, dErr := fetchRegistryManifestDigestWithClient(ctx, m.noProxyClient(0), m.registryBaseURL(), cleanRepo, cleanTag); dErr == nil {
		digest = d
	}
	digestNote := ""
	if digest != "" {
		digestNote = " (" + digest + ")"
	}
	m.printf("    Stored in chamber RAM registry: %s%s\n", targetRef, digestNote)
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
	runner := m.getDockerRunner()
	if err := ensureDockerAvailableWithRunner(ctx, runner, fmt.Sprintf("build Kueue from '%s'", srcPath)); err != nil {
		return "", "", err
	}
	if err := m.ensureRegistryStagedOrConnected(ctx, stageIfNeeded); err != nil {
		return "", "", err
	}

	cleanTag := sanitizeRegistryTag(tag)
	localTag := fmt.Sprintf("localhost:%d/kueue:%s", m.EffectiveRegistryPort(), cleanTag)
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

	m.printf("==> Building ad-hoc Kueue image from '%s' -> '%s'...\n", srcPath, localTag)
	builtLocal := false
	defer func() {
		if builtLocal {
			rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer rmCancel()
			removeEphemeralDockerTagWithRunner(rmCtx, runner, localTag)
		}
	}()

	res, bErr := runner(ctx, 900*time.Second, true, args...)
	if bErr != nil {
		if isExecNotFound(bErr) {
			return "", "", &DockerUnavailableError{
				Message: fmt.Sprintf("Docker CLI ('docker') is required to build Kueue from %q.", srcPath),
				Cause:   bErr,
			}
		}
		return "", "", fmt.Errorf("docker build %q failed: %w: %s", localTag, bErr, strings.TrimSpace(res.Stderr))
	}
	builtLocal = true
	return m.PushImageToChamberRegistry(ctx, localTag, "kueue", cleanTag, false)
}

func (m *ChamberManager) checkIfImageIsLocal(ctx context.Context, rawImg, regHost string) (bool, error) {
	exists, err := dockerImageExistsLocallyWithRunner(ctx, m.getDockerRunner(), rawImg)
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
		m.warnf("WARN: Skipping local Docker check for '%s' (%v); treating as a remote or already-pushed registry reference.\n", rawImg, err)
		return false, nil
	}
	return false, err
}

func pinImageDigest(ref, digest string) string {
	if digest != "" {
		return ref + "@" + digest
	}
	return ref
}

func resolveRegistryTargetTag(overrideTag, parsedQual string) string {
	if t := strings.TrimSpace(overrideTag); t != "" {
		return t
	}
	if parsedQual != "" && !strings.HasPrefix(parsedQual, "sha256:") {
		return parsedQual
	}
	return "adhoc"
}

func leafRepoName(repoPath, fallback string) string {
	if repoPath != "" {
		parts := strings.Split(repoPath, "/")
		return parts[len(parts)-1]
	}
	return fallback
}

func (m *ChamberManager) pushIfLocalImage(
	ctx context.Context,
	rawImg, regHost, repoPath, qual, defaultRepo, overrideTag string,
) (string, bool, error) {
	isLocal, err := m.checkIfImageIsLocal(ctx, rawImg, regHost)
	if err != nil {
		return "", false, err
	}
	if !isLocal {
		return rawImg, false, nil
	}
	targetRef, digest, err := m.PushImageToChamberRegistry(
		ctx, rawImg, leafRepoName(repoPath, defaultRepo), resolveRegistryTargetTag(overrideTag, qual), true,
	)
	if err != nil {
		return "", false, err
	}
	return pinImageDigest(targetRef, digest), true, nil
}

// PrepareAdhocKueueImageBeforeDeploy builds or pushes a local Kueue image into the chamber RAM registry before deploy.
func (m *ChamberManager) PrepareAdhocKueueImageBeforeDeploy(ctx context.Context) error {
	if m.shouldBuildKueueFromSource() {
		targetRef, digest, err := m.BuildAndPushKueueImage(ctx, m.KueueBuildDir, "adhoc", "", nil, true)
		if err != nil {
			return err
		}
		m.mu.Lock()
		m.resolvedKueueImage = pinImageDigest(targetRef, digest)
		m.mu.Unlock()
		return nil
	}

	rawImg := strings.TrimSpace(m.effectiveKueueImage())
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
	resolved, _, err := m.pushIfLocalImage(ctx, rawImg, regHost, repoPath, qual, "kueue", "")
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.resolvedKueueImage = resolved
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
			if doc == nil || doc.GetKind() != "Deployment" {
				continue
			}
			dep, err := schema.FromUnstructured[appsv1.Deployment](doc)
			if err != nil || dep == nil {
				return nil, fmt.Errorf("extension %q: decode Deployment/%s: %w", ext.Name, doc.GetName(), err)
			}
			depName := dep.Name
			for _, list := range [][]corev1.Container{
				dep.Spec.Template.Spec.Containers,
				dep.Spec.Template.Spec.InitContainers,
			} {
				for i := range list {
					ctr := &list[i]
					rawImg := strings.TrimSpace(ctr.Image)
					if rawImg == "" {
						continue
					}
					if _, done := resolved[rawImg]; done {
						continue
					}
					ctrName := ctr.Name
					pullPolicy := strings.TrimSpace(string(ctr.ImagePullPolicy))
					wasOverridden := ext.OverriddenContainers[[2]string{depName, ctrName}]
					regHost, repoPath, qual, err := schema.ParseImageRef(rawImg)
					if err != nil {
						return nil, err
					}
					if regHost != "" && pullPolicy != "Never" && !wasOverridden {
						continue
					}
					defaultRepo := "ext"
					if ctrName != "" {
						defaultRepo = ctrName
					} else if depName != "" {
						defaultRepo = depName
					}
					ref, pushed, err := m.pushIfLocalImage(ctx, rawImg, regHost, repoPath, qual, defaultRepo, "")
					if err != nil {
						return nil, err
					}
					if !pushed && pullPolicy == "Never" {
						return nil, fmt.Errorf(
							"extension %q Deployment %q container %q specifies image %q with imagePullPolicy=Never, which was not found in local Docker",
							ext.Name, depName, ctrName, rawImg,
						)
					}
					resolved[rawImg] = ref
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
	regHost, repoPath, qual, err := schema.ParseImageRef(rawImg)
	if err != nil {
		return "", err
	}

	resolved := rawImg
	if pushIfLocal {
		var pErr error
		resolved, _, pErr = m.pushIfLocalImage(ctx, rawImg, regHost, repoPath, qual, "kueue", tag)
		if pErr != nil {
			return "", pErr
		}
	}

	m.mu.Lock()
	m.resolvedKueueImage = resolved
	m.mu.Unlock()

	host, err := m.EnsureHostClient()
	if err != nil {
		return "", err
	}
	type containerImagePatch struct {
		Name            string            `json:"name"`
		Image           string            `json:"image"`
		ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy"`
	}
	type podTemplatePatch struct {
		Metadata struct {
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Spec struct {
			Containers []containerImagePatch `json:"containers"`
		} `json:"spec"`
	}
	var patch struct {
		Spec struct {
			Template podTemplatePatch `json:"template"`
		} `json:"spec"`
	}
	patch.Spec.Template.Metadata.Annotations = map[string]string{
		"kueue-optimizer.gke.io/kueue-image-updated-at": fmt.Sprintf("%.6f", float64(time.Now().UnixNano())/1e9),
	}
	patch.Spec.Template.Spec.Containers = []containerImagePatch{
		{
			Name:            "manager",
			Image:           resolved,
			ImagePullPolicy: corev1.PullAlways,
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return "", err
	}
	targetDep := "kueue-controller-manager"
	if _, gErr := host.GetDeployment(ctx, m.ChamberNamespace, targetDep); gErr != nil && apierrors.IsNotFound(gErr) {
		if _, spErr := host.GetDeployment(ctx, m.ChamberNamespace, schema.SinglePodChamberDeploymentName); spErr == nil {
			targetDep = schema.SinglePodChamberDeploymentName
			// If the image lives inside the chamber's own localhost NodePort registry and there is no
			// standalone Deployment/kwok-registry, recreating Deployment/kwok-chamber would wipe the
			// in-pod tmpfs registry before kubelet can pull the new image.
			if strings.HasPrefix(resolved, fmt.Sprintf("localhost:%d/", m.EffectiveRegistryPort())) {
				if _, regErr := host.GetDeployment(ctx, m.ChamberNamespace, "kwok-registry"); regErr != nil && apierrors.IsNotFound(regErr) {
					return "", fmt.Errorf(
						"cannot hot-swap local registry image %q into running single-pod deployment/%s in %q "+
							"because Recreate rollout wipes the in-pod tmpfs registry before image pull; "+
							"re-run without --skip-chamber-deploy or use default multi-pod mode",
						resolved, targetDep, m.ChamberNamespace,
					)
				}
			}
		}
	}
	m.printf("==> Updating deployment/%s in '%s' -> %s\n", targetDep, m.ChamberNamespace, resolved)
	if _, err := host.PatchDeployment(ctx, m.ChamberNamespace, targetDep, types.StrategicMergePatchType, patchBytes); err != nil {
		return "", err
	}
	if err := m.waitForDeploymentReady(ctx, targetDep, timeout); err != nil {
		return "", err
	}
	return resolved, nil
}
