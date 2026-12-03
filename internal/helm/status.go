package helm

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"
)

// ----------------------
// Helm Detail Data Model
// ----------------------

type HelmReleaseDetailResponse struct {
	Command       string
	Context       string
	Metadata      HelmReleaseMetadata
	Description   string
	UserValues    map[string]any
	ManifestItems []ManifestResourceItem
	Hooks         []HelmHookItem
	Notes         string
	LiveStatus    HelmLiveStatusCard
	Resources     []ManifestResourceItem
	TopValues     map[string]any
}

type HelmReleaseMetadata struct {
	Name        string
	Namespace   string
	Status      string
	Revision    int
	Chart       string
	AppVersion  string
	LastUpdated string
}

type ManifestResourceItem struct {
	Kind      string
	Name      string
	Namespace string
}

type HelmHookItem struct {
	Name    string
	Kind    string
	Events  []string
	Status  string
	LastRun string
}

type HelmLiveStatusCard struct {
	State        string
	Revision     int
	ChartVersion string
	AppVersion   string
	UpdatedAge   string
	ManagedPods  int
}

// ----------------------
// Main Reader Flow
// ----------------------

func GetReleaseDetails(ctx context.Context, clusterContext, namespace, releaseName string) (*HelmReleaseDetailResponse, error) {
	actionConfig, err := newActionConfig(ctx, clusterContext, namespace)
	if err != nil {
		return nil, fmt.Errorf("failed to init helm action config: %w", err)
	}

	statusClient := action.NewStatus(actionConfig)
	rel, err := statusClient.Run(releaseName)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch helm release %s: %w", releaseName, err)
	}

	metadata := buildReleaseMetadata(rel)
	description := ""
	notes := ""
	if rel.Info != nil {
		description = rel.Info.Description
		notes = rel.Info.Notes
	}

	userValues := cloneMapValues(rel.Config)
	manifestItems := parseManifestResources(rel.Manifest, namespace)
	hooks := mapReleaseHooks(rel.Hooks)
	topValues := extractTopValues(rel)
	managedPods := countManagedPods(ctx, clusterContext, namespace, releaseName, rel)
	liveStatus := buildHelmLiveStatus(rel, managedPods)

	return &HelmReleaseDetailResponse{
		Command:       fmt.Sprintf("helm status %s -n %s", rel.Name, rel.Namespace),
		Context:       clusterContext,
		Metadata:      metadata,
		Description:   description,
		UserValues:    userValues,
		ManifestItems: manifestItems,
		Hooks:         hooks,
		Notes:         notes,
		LiveStatus:    liveStatus,
		Resources:     manifestItems,
		TopValues:     topValues,
	}, nil
}

func buildReleaseMetadata(rel *release.Release) HelmReleaseMetadata {
	if rel == nil {
		return HelmReleaseMetadata{}
	}

	chartName := "unknown"
	chartVersion := ""
	appVersion := ""
	if rel.Chart != nil && rel.Chart.Metadata != nil {
		if rel.Chart.Metadata.Name != "" {
			chartName = rel.Chart.Metadata.Name
		}
		chartVersion = rel.Chart.Metadata.Version
		appVersion = rel.Chart.Metadata.AppVersion
	}

	statusStr := ""
	lastUpdated := ""
	if rel.Info != nil {
		statusStr = string(rel.Info.Status)
		if !rel.Info.LastDeployed.IsZero() {
			lastUpdated = formatHelmAge(rel.Info.LastDeployed.Time)
		}
	}

	chartLabel := chartName
	if chartVersion != "" {
		chartLabel = fmt.Sprintf("%s - %s", chartName, chartVersion)
	}

	return HelmReleaseMetadata{
		Name:        rel.Name,
		Namespace:   rel.Namespace,
		Status:      statusStr,
		Revision:    rel.Version,
		Chart:       chartLabel,
		AppVersion:  appVersion,
		LastUpdated: lastUpdated,
	}
}

type manifestHeader struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
}

func parseManifestResources(manifestYAML, defaultNamespace string) []ManifestResourceItem {
	items := make([]ManifestResourceItem, 0)
	if strings.TrimSpace(manifestYAML) == "" {
		return items
	}

	for _, doc := range strings.Split(manifestYAML, "\n---") {
		trimmed := strings.TrimSpace(doc)
		if trimmed == "" || trimmed == "---" {
			continue
		}

		var hdr manifestHeader
		if err := yaml.Unmarshal([]byte(trimmed), &hdr); err != nil {
			continue
		}
		if hdr.Kind == "" || hdr.Metadata.Name == "" {
			continue
		}

		ns := hdr.Metadata.Namespace
		if ns == "" {
			ns = defaultNamespace
		}

		items = append(items, ManifestResourceItem{
			Kind:      hdr.Kind,
			Name:      hdr.Metadata.Name,
			Namespace: ns,
		})
	}

	return items
}

func mapReleaseHooks(hooks []*release.Hook) []HelmHookItem {
	items := make([]HelmHookItem, 0, len(hooks))
	for _, h := range hooks {
		if h == nil {
			continue
		}

		events := make([]string, 0, len(h.Events))
		for _, ev := range h.Events {
			events = append(events, string(ev))
		}

		statusStr := ""
		lastRun := ""
		if !h.LastRun.CompletedAt.IsZero() {
			statusStr = string(h.LastRun.Phase)
			lastRun = formatHelmAge(h.LastRun.CompletedAt.Time)
		}

		items = append(items, HelmHookItem{
			Name:    h.Name,
			Kind:    h.Kind,
			Events:  events,
			Status:  statusStr,
			LastRun: lastRun,
		})
	}

	return items
}

func extractTopValues(rel *release.Release) map[string]any {
	merged := make(map[string]any)
	if rel == nil {
		return merged
	}
	if rel.Chart != nil && rel.Chart.Values != nil {
		merged = cloneMapValues(rel.Chart.Values)
	}
	if rel.Config != nil {
		for k, v := range cloneMapValues(rel.Config) {
			merged[k] = v
		}
	}
	return merged
}

func buildHelmLiveStatus(rel *release.Release, managedPods int) HelmLiveStatusCard {
	if rel == nil {
		return HelmLiveStatusCard{ManagedPods: managedPods}
	}

	state := ""
	updatedAge := ""
	if rel.Info != nil {
		state = string(rel.Info.Status)
		if !rel.Info.LastDeployed.IsZero() {
			updatedAge = formatHelmAge(rel.Info.LastDeployed.Time)
		}
	}

	chartVersion := ""
	appVersion := ""
	if rel.Chart != nil && rel.Chart.Metadata != nil {
		chartVersion = rel.Chart.Metadata.Version
		appVersion = rel.Chart.Metadata.AppVersion
	}

	return HelmLiveStatusCard{
		State:        state,
		Revision:     rel.Version,
		ChartVersion: chartVersion,
		AppVersion:   appVersion,
		UpdatedAge:   updatedAge,
		ManagedPods:  managedPods,
	}
}

func formatHelmAge(t time.Time) string {
	d := time.Since(t)
	if d < time.Minute {
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		hours := int(d.Hours())
		mins := int(d.Minutes()) % 60
		return fmt.Sprintf("%dh%dm ago", hours, mins)
	}
	days := int(d.Hours()) / 24
	hours := int(d.Hours()) % 24
	return fmt.Sprintf("%dd%dh ago", days, hours)
}

// Helper - newActionConfig - Initialize a helm v3 action.Configuration for a given context
func newActionConfig(ctx context.Context, clusterContext string, namespace string) (*action.Configuration, error) {
	restConfig, err := buildRestConfigForContext(clusterContext)
	if err != nil {
		return nil, fmt.Errorf("failed to build rest config for context %s: %w", clusterContext, err)
	}

	getter := newRESTClientGetter(restConfig, clusterContext, namespace)

	cfg := new(action.Configuration)
	err = cfg.Init(getter, namespace, "secrets", func(format string, v ...any) {
		slog.DebugContext(ctx, fmt.Sprintf(format, v...), "component", "helm", "context", clusterContext, "namespace", namespace)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize helm action config: %w", err)
	}

	return cfg, nil
}

func buildRestConfigForContext(clusterContext string) (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{}
	if clusterContext != "" {
		overrides.CurrentContext = clusterContext
	}

	clientConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	return clientConfig.ClientConfig()
}

// --- genericclioptions.RESTClientGetter Implementation ---

type restClientGetter struct {
	restConfig     *rest.Config
	clusterContext string
	namespace      string
}

var _ genericclioptions.RESTClientGetter = (*restClientGetter)(nil)

func newRESTClientGetter(restConfig *rest.Config, clusterContext, namespace string) genericclioptions.RESTClientGetter {
	return &restClientGetter{
		restConfig:     restConfig,
		clusterContext: clusterContext,
		namespace:      namespace,
	}
}

func (g *restClientGetter) ToRESTConfig() (*rest.Config, error) {
	return rest.CopyConfig(g.restConfig), nil
}

func (g *restClientGetter) ToDiscoveryClient() (discovery.CachedDiscoveryInterface, error) {
	cfg, err := g.ToRESTConfig()
	if err != nil {
		return nil, err
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return memory.NewMemCacheClient(dc), nil
}

func (g *restClientGetter) ToRESTMapper() (meta.RESTMapper, error) {
	dc, err := g.ToDiscoveryClient()
	if err != nil {
		return nil, err
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(dc)
	return restmapper.NewShortcutExpander(mapper, dc, nil), nil
}

func (g *restClientGetter) ToRawKubeConfigLoader() clientcmd.ClientConfig {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{}
	if g.clusterContext != "" {
		overrides.CurrentContext = g.clusterContext
	}
	if g.namespace != "" {
		overrides.Context.Namespace = g.namespace
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
}

// cloneMapValues deep-copies a Helm values map so mutations never affect internal chart/release structs.
func cloneMapValues(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src))
	if src == nil {
		return dst
	}

	for key, val := range src {
		dst[key] = cloneAnyValue(val)
	}

	return dst
}

// cloneAnyValue recursively deep-copies maps (including YAML v2 map[any]any) and slices.
func cloneAnyValue(val any) any {
	if val == nil {
		return nil
	}

	switch typed := val.(type) {
	case map[string]any:
		return cloneMapValues(typed)
	case map[any]any:
		converted := make(map[string]any, len(typed))
		for k, v := range typed {
			converted[fmt.Sprint(k)] = v
		}
		return cloneMapValues(converted)
	case []any:
		sliceCopy := make([]any, len(typed))
		for i, elem := range typed {
			sliceCopy[i] = cloneAnyValue(elem)
		}
		return sliceCopy
	default:
		return val
	}
}

// countManagedPods counts unique pods in the namespace belonging to this Helm release.
func countManagedPods(
	ctx context.Context,
	clusterContext string,
	namespace string,
	releaseName string,
	rel *release.Release,
) int {
	if releaseName == "" && rel != nil {
		releaseName = rel.Name
	}
	if releaseName == "" {
		return 0
	}

	clientset, err := GetClientForContext(clusterContext)
	if err != nil {
		return 0
	}

	labelSelectors := []string{
		fmt.Sprintf("app.kubernetes.io/instance=%s", releaseName),
		fmt.Sprintf("release=%s", releaseName),
	}

	matchedPodUIDs := make(map[types.UID]struct{})

	for _, selector := range labelSelectors {
		podList, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: selector,
		})
		if err != nil {
			continue
		}

		for _, pod := range podList.Items {
			matchedPodUIDs[pod.UID] = struct{}{}
		}
	}

	return len(matchedPodUIDs)
}

var (
	clientMu    sync.RWMutex
	clientByCtx = make(map[string]*kubernetes.Clientset)
)

// GetClientForContext returns a Kubernetes Clientset for the given kubeconfig context,
// caching it per context for reuse across calls.
func GetClientForContext(clusterContext string) (*kubernetes.Clientset, error) {
	clientMu.RLock()
	if cs, ok := clientByCtx[clusterContext]; ok && cs != nil {
		clientMu.RUnlock()
		return cs, nil
	}
	clientMu.RUnlock()

	restCfg, err := buildRestConfigForContext(clusterContext)
	if err != nil {
		return nil, fmt.Errorf("failed to build rest config for context %q: %w", clusterContext, err)
	}

	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes clientset for context %q: %w", clusterContext, err)
	}

	clientMu.Lock()
	clientByCtx[clusterContext] = cs
	clientMu.Unlock()

	return cs, nil
}
