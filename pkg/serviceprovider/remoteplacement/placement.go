package remoteplacement

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Placement selects where managed service controllers are installed.
type Placement string

const (
	// PlacementMCP installs service controllers on the managed control plane.
	PlacementMCP Placement = "mcp"
	// PlacementPlatform installs service controllers on the existing platform cluster,
	// targeting the remote MCP through its kubeconfig Secret.
	PlacementPlatform Placement = "platform"

	// CredentialHashAnnotation triggers pod rollouts when the MCP kubeconfig rotates.
	CredentialHashAnnotation = "open-control-plane.io/mcp-credential-hash"

	// KubeconfigSecretKey is the Secret data key holding the MCP kubeconfig bytes.
	KubeconfigSecretKey = "kubeconfig"
	// KubeconfigVolumeName is the volume name mounted into remote controller pods.
	KubeconfigVolumeName = "mcp-kubeconfig"
	// KubeconfigMountPath is the directory where the MCP kubeconfig Secret is mounted.
	KubeconfigMountPath = "/etc/open-control-plane/mcp"
	// KubeconfigFilePath is the full path written to the KUBECONFIG environment variable.
	KubeconfigFilePath = "/etc/open-control-plane/mcp/kubeconfig"
	// KubeconfigDefaultMode is the read-only file mode for the mounted kubeconfig.
	KubeconfigDefaultMode = int32(0o444)
)

// Validate checks whether the controller placement value is supported.
func (p Placement) Validate() error {
	if p != PlacementMCP && p != PlacementPlatform {
		return fmt.Errorf("service controller cluster must be %q or %q, got %q", PlacementMCP, PlacementPlatform, p)
	}
	return nil
}

// IsPlatform reports whether controllers are placed on the platform cluster.
func (p Placement) IsPlatform() bool {
	return p == PlacementPlatform
}

// EnsureNamespace creates namespace on the platform cluster if it does not yet exist.
func EnsureNamespace(ctx context.Context, platformClient client.Client, namespace string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
	if _, err := ctrl.CreateOrUpdate(ctx, platformClient, ns, func() error { return nil }); err != nil {
		return fmt.Errorf("failed to ensure namespace %q on platform cluster: %w", namespace, err)
	}
	return nil
}

// ReadCredential reads the kubeconfig bytes from sourceKey and returns both the
// raw bytes and their hex-encoded SHA256 digest.
func ReadCredential(ctx context.Context, sourceClient client.Client, sourceKey client.ObjectKey) ([]byte, string, error) {
	original := &corev1.Secret{}
	if err := sourceClient.Get(ctx, sourceKey, original); err != nil {
		return nil, "", fmt.Errorf("failed to read MCP access credential: %w", err)
	}
	data := original.Data[KubeconfigSecretKey]
	if len(data) == 0 {
		return nil, "", fmt.Errorf("MCP access credential %s does not contain %s", sourceKey, KubeconfigSecretKey)
	}
	copied := append([]byte(nil), data...)
	return copied, fmt.Sprintf("%x", sha256.Sum256(copied)), nil
}

// EnsureCredential copies the MCP kubeconfig Secret from sourceKey into
// targetNamespace/secretName on the platform cluster and returns the hex-encoded
// SHA256 digest of the kubeconfig bytes.
func EnsureCredential(ctx context.Context, platformClient client.Client, targetNamespace, secretName string, sourceKey client.ObjectKey) (string, error) {
	if targetNamespace == "" || secretName == "" {
		return "", fmt.Errorf("target namespace and credential secret name must be set")
	}
	data, hash, err := ReadCredential(ctx, platformClient, sourceKey)
	if err != nil {
		return "", err
	}

	target := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: targetNamespace,
		},
	}
	if _, err := ctrl.CreateOrUpdate(ctx, platformClient, target, func() error {
		target.Type = corev1.SecretTypeOpaque
		target.Data = map[string][]byte{KubeconfigSecretKey: data}
		return nil
	}); err != nil {
		return "", fmt.Errorf("failed to reconcile MCP credential copy %s/%s: %w", targetNamespace, secretName, err)
	}

	return hash, nil
}

// DeleteCredential removes targetNamespace/secretName from the platform cluster
// and reports whether it still exists.
func DeleteCredential(ctx context.Context, platformClient client.Client, targetNamespace, secretName string) (bool, error) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: targetNamespace,
		},
	}
	if err := platformClient.Delete(ctx, secret); client.IgnoreNotFound(err) != nil {
		return false, fmt.Errorf("failed to delete MCP credential copy %s/%s: %w", targetNamespace, secretName, err)
	}
	err := platformClient.Get(ctx, client.ObjectKeyFromObject(secret), secret)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to check MCP credential copy %s/%s: %w", targetNamespace, secretName, err)
	}
	return true, nil
}

// ReplicateImagePullSecrets copies named pull Secrets from sourceNamespace to
// targetNamespace on the platform cluster.
func ReplicateImagePullSecrets(ctx context.Context, platformClient client.Client, sourceNamespace, targetNamespace string, secretNames []string) error {
	for _, name := range secretNames {
		if name == "" {
			continue
		}
		source := &corev1.Secret{}
		if err := platformClient.Get(ctx, client.ObjectKey{Name: name, Namespace: sourceNamespace}, source); err != nil {
			return fmt.Errorf("failed to get image pull secret %q from namespace %q: %w", name, sourceNamespace, err)
		}
		if sourceNamespace == targetNamespace {
			continue
		}
		target := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: targetNamespace,
			},
		}
		if _, err := ctrl.CreateOrUpdate(ctx, platformClient, target, func() error {
			target.Data = source.Data
			target.Type = source.Type
			return nil
		}); err != nil {
			return fmt.Errorf("failed to replicate image pull secret %q to namespace %q: %w", name, targetNamespace, err)
		}
	}
	return nil
}

// PatchSpec describes a Kustomize patch targeting a Kubernetes resource selector.
// Callers using Flux HelmRelease map each PatchSpec directly into a kustomize.Patch
// without pulling Flux types into opencontrolplane-runtime.
type PatchSpec struct {
	TargetKind          string
	TargetName          string
	TargetLabelSelector string
	Patch               string
}

// DeploymentPatchOptions configures chart-agnostic Kustomize post-render patches
// for running a service controller Deployment on the platform cluster against a remote MCP.
type DeploymentPatchOptions struct {
	// CredentialSecret is the copied MCP kubeconfig Secret name in the tenant namespace.
	CredentialSecret string
	// CredentialHash is written to the pod template annotation to roll pods on rotation.
	CredentialHash string
	// ContainerName is the controller container name inside the chart's Deployment.
	ContainerName string
	// DeploymentName optionally restricts the Deployment patch to a specific Deployment name.
	DeploymentName string
	// DeploymentLabelSelector optionally restricts the Deployment patch via a Kubernetes label selector.
	DeploymentLabelSelector string
}

// PostRenderPatches returns chart-agnostic Kustomize patches that:
//  1. Remove chart-rendered CustomResourceDefinition manifests so templated CRDs cannot
//     be installed onto or conflict on the shared platform cluster.
//  2. Remove chart-rendered ClusterRole, ClusterRoleBinding, Role, and RoleBinding resources
//     so per-tenant controllers hold zero platform RBAC.
//  3. Strategic-merge patch matching Deployments to disable ServiceAccount token automount,
//     annotate pods with the MCP credential hash, mount the MCP kubeconfig Secret read-only,
//     and set KUBECONFIG on the controller container.
func PostRenderPatches(opts DeploymentPatchOptions) ([]PatchSpec, error) {
	if opts.CredentialSecret == "" {
		return nil, fmt.Errorf("MCP credential secret name must be set")
	}
	if opts.ContainerName == "" {
		return nil, fmt.Errorf("controller container name must be set")
	}

	deploymentPatch := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name": "all",
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]any{
						CredentialHashAnnotation: opts.CredentialHash,
					},
				},
				"spec": map[string]any{
					"automountServiceAccountToken": false,
					"volumes": []map[string]any{
						{
							"name": KubeconfigVolumeName,
							"secret": map[string]any{
								"secretName":  opts.CredentialSecret,
								"defaultMode": KubeconfigDefaultMode,
								"items": []map[string]any{
									{
										"key":  KubeconfigSecretKey,
										"path": KubeconfigSecretKey,
									},
								},
							},
						},
					},
					"containers": []map[string]any{
						{
							"name": opts.ContainerName,
							"env": []map[string]any{
								{
									"name":  "KUBECONFIG",
									"value": KubeconfigFilePath,
								},
							},
							"volumeMounts": []map[string]any{
								{
									"name":      KubeconfigVolumeName,
									"mountPath": KubeconfigMountPath,
									"readOnly":  true,
								},
							},
						},
					},
				},
			},
		},
	}

	deploymentPatchJSON, err := json.Marshal(deploymentPatch)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal deployment patch: %w", err)
	}

	return []PatchSpec{
		deletePatch("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
		deletePatch("rbac.authorization.k8s.io/v1", "ClusterRole"),
		deletePatch("rbac.authorization.k8s.io/v1", "ClusterRoleBinding"),
		deletePatch("rbac.authorization.k8s.io/v1", "Role"),
		deletePatch("rbac.authorization.k8s.io/v1", "RoleBinding"),
		{
			TargetKind:          "Deployment",
			TargetName:          opts.DeploymentName,
			TargetLabelSelector: opts.DeploymentLabelSelector,
			Patch:               string(deploymentPatchJSON),
		},
	}, nil
}

func deletePatch(apiVersion, kind string) PatchSpec {
	return PatchSpec{
		TargetKind: kind,
		Patch: fmt.Sprintf(`$patch: delete
apiVersion: %s
kind: %s
metadata:
  name: all`, apiVersion, kind),
	}
}
