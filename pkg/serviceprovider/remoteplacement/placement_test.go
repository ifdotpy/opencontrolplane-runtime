package remoteplacement

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/openmcp-project/controller-utils/pkg/clusters"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	return s
}

func TestPlacementValidate(t *testing.T) {
	assert.NoError(t, PlacementMCP.Validate())
	assert.NoError(t, PlacementPlatform.Validate())
	assert.False(t, PlacementMCP.IsPlatform())
	assert.True(t, PlacementPlatform.IsPlatform())
	assert.Error(t, Placement("invalid").Validate())
}

func TestRegisteredNamespaceAccessKey(t *testing.T) {
	key, err := RegisteredNamespaceAccessKey("openmcp-abc", client.ObjectKey{Namespace: "openmcp-abc", Name: "default"})
	require.NoError(t, err)
	assert.Equal(t, client.ObjectKey{Namespace: "openmcp-abc", Name: "default"}, key)

	_, err = RegisteredNamespaceAccessKey("openmcp-abc", client.ObjectKey{Namespace: "other", Name: "default"})
	assert.Error(t, err)

	_, err = RegisteredNamespaceAccessKey("", client.ObjectKey{Namespace: "openmcp-abc", Name: "default"})
	assert.Error(t, err)
}

func TestEnsureAndDeleteCredential(t *testing.T) {
	ctx := context.Background()
	raw := []byte("apiVersion: v1\nkind: Config\n")
	src := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "ocm--default--mcp-kubeconfig", Namespace: "tenant-a"},
		Data:       map[string][]byte{KubeconfigSecretKey: raw},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(src).Build()

	hash, err := EnsureCredential(ctx, c, "tenant-a", "sp-ocm-mcp-access", client.ObjectKeyFromObject(src))
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("%x", sha256.Sum256(raw)), hash)

	copied := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "tenant-a", Name: "sp-ocm-mcp-access"}, copied))
	assert.Equal(t, raw, copied.Data[KubeconfigSecretKey])

	exists, err := DeleteCredential(ctx, c, "tenant-a", "sp-ocm-mcp-access")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestEnsureCredentialErrors(t *testing.T) {
	ctx := context.Background()
	emptySrc := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "empty", Namespace: "tenant-a"},
		Data:       map[string][]byte{},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(emptySrc).Build()

	_, err := EnsureCredential(ctx, c, "tenant-a", "sp-ocm-mcp-access", client.ObjectKeyFromObject(emptySrc))
	assert.Error(t, err)

	_, err = EnsureCredential(ctx, c, "", "sp-ocm-mcp-access", client.ObjectKeyFromObject(emptySrc))
	assert.Error(t, err)
}

func TestReplicateImagePullSecrets(t *testing.T) {
	ctx := context.Background()
	pull := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "ghcr-pull", Namespace: "ocp-shared"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{}}`)},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pull).Build()

	require.NoError(t, ReplicateImagePullSecrets(ctx, c, "ocp-shared", "tenant-a", []string{"", "ghcr-pull"}))

	dst := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "tenant-a", Name: "ghcr-pull"}, dst))
	assert.Equal(t, corev1.SecretTypeDockerConfigJson, dst.Type)
	assert.Equal(t, pull.Data, dst.Data)
}

func TestPostRenderPatches(t *testing.T) {
	patches, err := PostRenderPatches(DeploymentPatchOptions{
		CredentialSecret:        "sp-kro-mcp-access",
		CredentialHash:          "deadbeef",
		ContainerName:           "kro",
		DeploymentName:          "kro",
		DeploymentLabelSelector: "app.kubernetes.io/name=kro",
	})
	require.NoError(t, err)
	require.Len(t, patches, 6)
	assert.Equal(t, []string{"CustomResourceDefinition", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding", "Deployment"},
		[]string{patches[0].TargetKind, patches[1].TargetKind, patches[2].TargetKind, patches[3].TargetKind, patches[4].TargetKind, patches[5].TargetKind})
	assert.Contains(t, patches[0].Patch, "apiextensions.k8s.io/v1")
	assert.Contains(t, patches[0].Patch, "$patch: delete")
	assert.Equal(t, "kro", patches[5].TargetName)
	assert.Equal(t, "app.kubernetes.io/name=kro", patches[5].TargetLabelSelector)

	var dep map[string]any
	require.NoError(t, json.Unmarshal([]byte(patches[5].Patch), &dep))
	spec := dep["spec"].(map[string]any)["template"].(map[string]any)
	ann := spec["metadata"].(map[string]any)["annotations"].(map[string]any)
	assert.Equal(t, "deadbeef", ann[CredentialHashAnnotation])
	podSpec := spec["spec"].(map[string]any)
	assert.Equal(t, false, podSpec["automountServiceAccountToken"])
	container := podSpec["containers"].([]any)[0].(map[string]any)
	assert.Equal(t, "kro", container["name"])

	_, err = PostRenderPatches(DeploymentPatchOptions{ContainerName: "kro"})
	assert.Error(t, err)
	_, err = PostRenderPatches(DeploymentPatchOptions{CredentialSecret: "s"})
	assert.Error(t, err)
}

func TestNewOnboardingManagersValidation(t *testing.T) {
	_, _, err := NewOnboardingManagers(nil, nil, "ns", "", manager.Options{}, testScheme(t))
	assert.ErrorContains(t, err, "onboarding cluster")

	_, _, err = NewOnboardingManagers(nil, clusters.New("onboarding"), "ns", "", manager.Options{}, testScheme(t))
	assert.ErrorContains(t, err, "onboarding cluster")

	_, _, err = NewOnboardingManagers(nil, nil, "ns", "openmcp.cloud/onboarding-kubeconfig", manager.Options{}, testScheme(t))
	assert.ErrorContains(t, err, "platform cluster")

	_, _, err = NewOnboardingManagers(clusters.New("platform"), nil, "ns", "openmcp.cloud/onboarding-kubeconfig", manager.Options{}, testScheme(t))
	assert.ErrorContains(t, err, "platform cluster")
}
