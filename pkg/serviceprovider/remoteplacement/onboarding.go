package remoteplacement

import (
	"context"
	"fmt"

	"github.com/openmcp-project/controller-utils/pkg/clusters"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"
	"sigs.k8s.io/multicluster-runtime/providers/kubeconfig"
)

// RegisteredNamespaceAccessKey validates that an onboarding object's namespace matches
// the globally unique registered onboarding namespace carried by its registration Secret.
// Objects outside that namespace are rejected before resolving any platform credentials.
func RegisteredNamespaceAccessKey(clusterName string, key client.ObjectKey) (client.ObjectKey, error) {
	if clusterName == "" || key.Namespace != clusterName {
		return client.ObjectKey{}, fmt.Errorf("object namespace %q does not match registered onboarding namespace %q", key.Namespace, clusterName)
	}
	return key, nil
}

// NewOnboardingManagers selects single-cluster or Secret-based multicluster onboarding.
// When label is empty, it falls back to a standard single-cluster manager on onboarding.
func NewOnboardingManagers(platform, onboarding *clusters.Cluster, namespace, label string, options manager.Options, onboardingScheme *runtime.Scheme) (manager.Manager, mcmanager.Manager, error) {
	if label == "" {
		if onboarding == nil || onboarding.RESTConfig() == nil {
			return nil, nil, fmt.Errorf("onboarding cluster with REST config is required when onboarding secret label is empty")
		}
		mgr, err := manager.New(onboarding.RESTConfig(), options)
		return mgr, nil, err
	}
	if platform == nil || platform.RESTConfig() == nil {
		return nil, nil, fmt.Errorf("platform cluster with REST config is required for multicluster onboarding")
	}
	if namespace == "" {
		return nil, nil, fmt.Errorf("pod namespace is required for multicluster onboarding")
	}
	provider := kubeconfig.New(kubeconfig.Options{
		Namespace:             namespace,
		KubeconfigSecretLabel: label,
		ClusterOptions:        []cluster.Option{func(o *cluster.Options) { o.Scheme = onboardingScheme }},
	})
	options.LeaderElectionNamespace = namespace
	options.Cache.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	if options.Cache.ByObject == nil {
		options.Cache.ByObject = map[client.Object]cache.ByObject{}
	}
	// Restrict the local Secret informer to labelled registration Secrets so removing
	// the label delivers a watch deletion event and disengages the tenant cluster.
	options.Cache.ByObject[&corev1.Secret{}] = cache.ByObject{
		Namespaces: map[string]cache.Config{
			namespace: {
				LabelSelector: labels.SelectorFromSet(labels.Set{label: "true"}),
			},
		},
	}
	mgr, err := mcmanager.New(platform.RESTConfig(), provider, options)
	if err != nil {
		return nil, nil, err
	}
	if err := provider.SetupWithManager(context.Background(), mgr); err != nil {
		return nil, nil, err
	}
	return mgr.GetLocalManager(), mgr, nil
}
