package k8s

import (
	"context"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	//"k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	//"k8s.io/apimachinery/pkg/util/intstr"
	//v1 "k8s.io/client-go/applyconfigurations/apps/v1"
	"k8s.io/client-go/kubernetes"
	//"k8s.io/client-go/scale/scheme/appsv1beta1"
	//"sigs.k8s.io/kustomize/api/filters/namespace"
	appsv1 "k8s.io/api/apps/v1"
)

// ----------------------------
// Pod Detail data model
// ----------------------------

type PodDetailResponse struct {
	Command        string
	Context        string
	Metadata       PodMetadataSection
	Labels         map[string]string
	Annotations    map[string]string
	Containers     []ContainerDetail
	Conditions     []PodConditionItem
	Volumes        []VolumeItem
	Events         []PodEventItem
	LiveStatus     PodLiveStatusCard
	Deployment     *DeploymentSummary
	AttachedConfig AttachedConfigCard
	Service        *ServiceSummary
}

type PodMetadataSection struct {
	Name           string
	Namespace      string
	PriorityClass  string
	ServiceAccount string
	Node           string
	PodIP          string
	ControlledBy   string
	QoClass        string
	RestartPolicy  string
}

type ContainerDetail struct {
	Name           string
	Image          string
	Ports          []string
	Requests       map[string]string
	Limits         map[string]string
	LivenessProbe  string
	ReadinessProbe string
	Mounts         []string
	EnvVars        []EnvVarItem
}

type EnvVarItem struct {
	Name      string
	Value     string
	ValueFrom string
}

type PodConditionItem struct {
	Type   string
	Status string
	Reason string
}

type VolumeItem struct {
	Name          string
	SourceSummary string
}

type PodEventItem struct {
	Type    string
	Reason  string
	Message string
	Count   int32
	Age     string
}

type PodLiveStatusCard struct {
	Phase    string
	Restarts int32
	CPU      string
	Memory   string
	Age      string
	Image    string
}

type DeploymentSummary struct {
	Name     string
	Replicas string
	Strategy string
}

type AttachedConfigCard struct {
	ConfigMaps []string
	Secrets    []string
}

type ServiceSummary struct {
	Name      string
	Type      string
	ClusterIP string
	Ports     []string
}

// -----------------------
// Builder / Reader Flow
// -----------------------

// Method GetPodDetails
func GetPodDetails(ctx context.Context, clusterContext, namespace, podName string) (*PodDetailResponse, error) {
	clientset, err := GetClientForContext(clusterContext)
	if err != nil {
		return nil, err
	}

	pod, err := clientset.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	// Fetch Pod-Scoped Events
	events := fetchPodEvents(ctx, clientset, namespace, pod)

	//Resolve Owning Replicasets -> Deployment
	deploymentInfo := resolveParentDeployment(ctx, clientset, namespace, pod)

	// Find matching service in same namespace whose selector matches pod.Labels
	serviceInfo := findMatchingService(ctx, clientset, namespace, pod.Labels)

	// Extract configmaps and secrets from volumes and container refers
	attachedConfig := extractAttachedConfig(pod)

	// Map Containers, probes, mounts, env vars, conditions and Live status summary
	containers := mapContainers(pod)
	conditions := mapConditions(pod)
	volumes := mapVolumes(pod)
	liveStatus := buildLiveStatus(pod)

	return &PodDetailResponse{
		Command:        fmt.Sprintf("Kubectl describe pod %s -n %s", pod.Name, pod.Namespace),
		Context:        clusterContext,
		Metadata:       buildMetadata(pod),
		Labels:         pod.Labels,
		Annotations:    pod.Annotations,
		Containers:     containers,
		Conditions:     conditions,
		Volumes:        volumes,
		Events:         events,
		LiveStatus:     liveStatus,
		Deployment:     deploymentInfo,
		AttachedConfig: attachedConfig,
		Service:        serviceInfo,
	}, nil

}

// ================================
// Helpers for Pod Details
// ================================
func resolveParentDeployment(ctx context.Context, clientset kubernetes.Interface, namespace string, pod *corev1.Pod) *DeploymentSummary {
	owner := findOwnerRef(pod.OwnerReferences, "ReplicaSet")
	if owner == nil {
		return nil
	}

	rs, err := clientset.AppsV1().ReplicaSets(namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil {
		return nil
	}

	deployOwner := findOwnerRef(rs.OwnerReferences, "Deployment")
	if deployOwner == nil {
		return nil
	}

	deploy, err := clientset.AppsV1().Deployments(namespace).Get(ctx, deployOwner.Name, metav1.GetOptions{})
	if err != nil {
		return nil
	}

	return formatDeploymentSummary(deploy)
}

// Helper - Foramts deployment summary including metadata, desired replicas, and rollout strategy
func formatDeploymentSummary(deploy *appsv1.Deployment) *DeploymentSummary {
	if deploy == nil {
		return nil
	}

	var desired int32 = 1
	if deploy.Spec.Replicas != nil {
		desired = *deploy.Spec.Replicas
	}

	replicasText := fmt.Sprintf("%d desired", desired)

	strategyText := string(deploy.Spec.Strategy.Type)
	if deploy.Spec.Strategy.Type == appsv1.RollingUpdateDeploymentStrategyType && deploy.Spec.Strategy.RollingUpdate != nil {
		surge := "25%"
		unavailable := "25%"

		if deploy.Spec.Strategy.RollingUpdate.MaxSurge != nil {
			surge = deploy.Spec.Strategy.RollingUpdate.MaxSurge.String()
		}
		if deploy.Spec.Strategy.RollingUpdate.MaxUnavailable != nil {
			unavailable = deploy.Spec.Strategy.RollingUpdate.MaxUnavailable.String()
		}

		strategyText = fmt.Sprintf("RollingUpdate - maxSurge %s, maxUnavailable %s", surge, unavailable)
	}

	return &DeploymentSummary{
		Name:     deploy.Name,
		Replicas: replicasText,
		Strategy: strategyText,
	}
}

// Helper- findOwnerRef - finds a matching OwnerReference by Kind
func findOwnerRef(ownerRefs []metav1.OwnerReference, targetKind string) *metav1.OwnerReference {
	for _, ref := range ownerRefs {
		if ref.Kind == targetKind {
			return &ref
		}
	}
	return nil
}

// Helper - LabelMatchSelector - Checks whether podLabels satisfies every key/value pair in a service selector
func labelMatchSelector(podLabels map[string]string, selector map[string]string) bool {
	if len(selector) == 0 {
		return false
	}

	for selKey, selVal := range selector {
		podVal, exists := podLabels[selKey]
		if !exists || podVal != selVal {
			return false
		}
	}
	return true
}

// --------------------------------------------------------------------------
// Helper: fetchPodEvents
// Lists CoreV1 events in pod's namespace and filters those to targetting pod
// --------------------------------------------------------------------------
func fetchPodEvents(ctx context.Context, clientset kubernetes.Interface, namespace string, pod *corev1.Pod) []PodEventItem {
	results := make([]PodEventItem, 0)

	// Filter at API server by invilvedObject kind and name for efficiency
	fieldSelector := fmt.Sprintf("involvedObject.kind=Pod,involvedObject.name=%s", pod.Name)

	eventList, err := clientset.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{
		FieldSelector: fieldSelector,
	})
	if err != nil {
		return results
	}

	for _, ev := range eventList.Items {
		// Ensure event belongs to this exact pod instance where UID is present
		if ev.InvolvedObject.UID != "" && ev.InvolvedObject.UID != pod.UID {
			continue
		}

		count := ev.Count
		if count == 0 && ev.Series != nil {
			count = ev.Series.Count
		}

		// prefer LastTimeStamp; fall back to EventTime or Series.LastObservedTime for events for events v1/v1beta1
		lastSeen := ev.LastTimestamp.Time
		if lastSeen.IsZero() {
			lastSeen = ev.EventTime.Time
		}

		if lastSeen.IsZero() && ev.Series != nil {
			lastSeen = ev.Series.LastObservedTime.Time
		}

		age := formatRelativeAge(lastSeen)

		results = append(results, PodEventItem{
			Type:    ev.Type,
			Reason:  ev.Reason,
			Message: ev.Message,
			Count:   count,
			Age:     age,
		})
	}
	return results
}

// formatRelativeAge formats a timestamp into a compact kubectl-style duration (e.g., "8s", "2d10h").
func formatRelativeAge(t time.Time) string {
	if t.IsZero() {
		return "unknown"
	}

	d := time.Since(t)
	if d < 0 {
		d = 0
	}

	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		hours := int(d.Hours())
		mins := int(d.Minutes()) % 60
		if mins == 0 {
			return fmt.Sprintf("%dh", hours)
		}
		return fmt.Sprintf("%dh%dm", hours, mins)
	default:
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		if hours == 0 {
			return fmt.Sprintf("%dd", days)
		}
		return fmt.Sprintf("%dd%dh", days, hours)
	}
}

func findMatchingService(ctx context.Context, clientset kubernetes.Interface, namespace string, podLabels map[string]string) *ServiceSummary {
	if len(podLabels) == 0 {
		return nil
	}

	svcList, err := clientset.CoreV1().Services(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil
	}

	for _, svc := range svcList.Items {
		if len(svc.Spec.Selector) == 0 {
			continue
		}
		if labelMatchSelector(podLabels, svc.Spec.Selector) {
			return mapServiceSummary(svc)
		}
	}
	return nil
}

func mapServiceSummary(svc corev1.Service) *ServiceSummary {
	ports := make([]string, 0, len(svc.Spec.Ports))
	for _, p := range svc.Spec.Ports {
		protocol := string(p.Protocol)
		if protocol == "" {
			protocol = string(corev1.ProtocolTCP)
		}

		var portStr string
		switch p.TargetPort.Type {
		case intstr.String:
			// Named targetPort (e.g., "http")
			if p.TargetPort.StrVal != "" {
				portStr = fmt.Sprintf("%d/%s -> targetPort %s", p.Port, protocol, p.TargetPort.StrVal)
			} else {
				// Fallback if TargetPort wasn't explicitly set (defaults to Port)
				portStr = fmt.Sprintf("%d/%s -> %d/%s", p.Port, protocol, p.Port, protocol)
			}
		default:
			// Numeric targetPort (intstr.Int)
			targetPort := p.TargetPort.IntVal
			if targetPort == 0 {
				targetPort = p.Port
			}

			if p.Name != "" {
				portStr = fmt.Sprintf("%d/%s -> %d/%s (%s)", p.Port, protocol, targetPort, protocol, p.Name)
			} else {
				portStr = fmt.Sprintf("%d/%s -> %d/%s", p.Port, protocol, targetPort, protocol)
			}
		}

		ports = append(ports, portStr)
	}

	svcType := string(svc.Spec.Type)
	if svcType == "" {
		svcType = string(corev1.ServiceTypeClusterIP)
	}

	return &ServiceSummary{
		Name:      svc.Name,
		Type:      svcType,
		ClusterIP: svc.Spec.ClusterIP,
		Ports:     ports,
	}
}

// Helper - extractAttachedConfig - collects unique ConfigMap and Secret names referenced by volumes and container env vars
func extractAttachedConfig(pod *corev1.Pod) AttachedConfigCard {
	configMaps := make(map[string]struct{})
	secrets := make(map[string]struct{})

	for _, vol := range pod.Spec.Volumes {
		if vol.ConfigMap != nil && vol.ConfigMap.Name != "" {
			configMaps[vol.ConfigMap.Name] = struct{}{}
		}
		if vol.Secret != nil && vol.Secret.SecretName != "" {
			secrets[vol.Secret.SecretName] = struct{}{}
		}
		if vol.Projected != nil {
			for _, src := range vol.Projected.Sources {
				if src.ConfigMap != nil && src.ConfigMap.Name != "" {
					configMaps[src.ConfigMap.Name] = struct{}{}
				}
				if src.Secret != nil && src.Secret.Name != "" {
					secrets[src.Secret.Name] = struct{}{}
				}
			}
		}
	}

	for _, c := range pod.Spec.Containers {
		for _, envFrom := range c.EnvFrom {
			if envFrom.ConfigMapRef != nil && envFrom.ConfigMapRef.Name != "" {
				configMaps[envFrom.ConfigMapRef.Name] = struct{}{}
			}
			if envFrom.SecretRef != nil && envFrom.SecretRef.Name != "" {
				secrets[envFrom.SecretRef.Name] = struct{}{}
			}
		}

		for _, env := range c.Env {
			if env.ValueFrom != nil {
				if env.ValueFrom.ConfigMapKeyRef != nil && env.ValueFrom.ConfigMapKeyRef.Name != "" {
					configMaps[env.ValueFrom.ConfigMapKeyRef.Name] = struct{}{}
				}
				if env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name != "" {
					secrets[env.ValueFrom.SecretKeyRef.Name] = struct{}{}
				}
			}
		}
	}

	return AttachedConfigCard{
		ConfigMaps: sortedKeys(configMaps),
		Secrets:    sortedKeys(secrets),
	}
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Helper - mapContainers - Maps Container specs, probes, mounts, resources requests/limits
func mapContainers(pod *corev1.Pod) []ContainerDetail {
	result := make([]ContainerDetail, 0)

	for _, c := range pod.Spec.Containers {
		ports := make([]string, 0)
		for _, p := range c.Ports {
			label := fmt.Sprintf("%d/%s", p.ContainerPort, string(p.Protocol))
			if p.Name != "" {
				label = fmt.Sprintf("%s (%s)", label, p.Name)
			}
			ports = append(ports, label)
		}

		requests := map[string]string{}
		for resName, qty := range c.Resources.Requests {
			requests[string(resName)] = qty.String()
		}

		limits := map[string]string{}
		for resName, qty := range c.Resources.Limits {
			limits[string(resName)] = qty.String()
		}

		mounts := make([]string, 0)
		for _, m := range c.VolumeMounts {
			mode := "rw"
			if m.ReadOnly {
				mode = "ro"
			}
			mounts = append(mounts, fmt.Sprintf("%s from %s (%s)", m.MountPath, m.Name, mode))
		}

		envVars := make([]EnvVarItem, 0)
		for _, env := range c.Env {
			item := EnvVarItem{Name: env.Name, Value: env.Value}
			if env.ValueFrom != nil {
				if env.ValueFrom.FieldRef != nil {
					item.ValueFrom = fmt.Sprintf("fieldRef: %s", env.ValueFrom.FieldRef.FieldPath)
				} else if env.ValueFrom.SecretKeyRef != nil {
					item.ValueFrom = fmt.Sprintf("secretKeyRef: %s/%s", env.ValueFrom.SecretKeyRef.Name, env.ValueFrom.SecretKeyRef.Key)
				} else if env.ValueFrom.ConfigMapKeyRef != nil {
					item.ValueFrom = fmt.Sprintf("configMapKeyRef: %s/%s", env.ValueFrom.ConfigMapKeyRef.Name, env.ValueFrom.ConfigMapKeyRef.Key)
				}
			}
			envVars = append(envVars, item)
		}

		result = append(result, ContainerDetail{
			Name:           c.Name,
			Image:          c.Image,
			Ports:          ports,
			Requests:       requests,
			Limits:         limits,
			LivenessProbe:  formatProbe(c.LivenessProbe),
			ReadinessProbe: formatProbe(c.ReadinessProbe),
			Mounts:         mounts,
			EnvVars:        envVars,
		})
	}
	return result
}

// Helper - mapConditions - Maps pod status conditions and waiting reasons such as CrashLoopBackOff
func mapConditions(pod *corev1.Pod) []PodConditionItem {
	items := make([]PodConditionItem, 0)

	waitingReason := findPrimaryWaitingReason(pod.Status.ContainerStatuses)

	for _, cond := range pod.Status.Conditions {
		reason := cond.Reason
		if string(cond.Type) == "Ready" && string(cond.Status) != "True" && waitingReason != "" {
			reason = waitingReason
		}

		items = append(items, PodConditionItem{
			Type:   string(cond.Type),
			Status: string(cond.Status),
			Reason: reason,
		})
	}
	return items
}

// Helper - mapVolume - Formats pod volume sources into readable summary lines
func mapVolumes(pod *corev1.Pod) []VolumeItem {
	items := make([]VolumeItem, 0)

	for _, vol := range pod.Spec.Volumes {
		summary := "Other volume source"
		if vol.ConfigMap != nil {
			opt := boolOrFalse(vol.ConfigMap.Optional)
			summary = fmt.Sprintf("ConfigMap: %s (optional: %t)", vol.ConfigMap.Name, opt)
		} else if vol.Secret != nil {
			opt := boolOrFalse(vol.Secret.Optional)
			summary = fmt.Sprintf("Secret: %s (optional: %t)", vol.Secret.SecretName, opt)
		} else if vol.Projected != nil {
			summary = "Projected (token, root CA, namespace)"
		} else if vol.EmptyDir != nil {
			summary = "EmptyDir"
		} else if vol.PersistentVolumeClaim != nil {
			summary = fmt.Sprintf("PersistentVolumeClaim: %s", vol.PersistentVolumeClaim.ClaimName)
		}

		items = append(items, VolumeItem{
			Name:          vol.Name,
			SourceSummary: summary,
		})
	}
	return items
}

func boolOrFalse(b *bool) bool {
	if b == nil {
		return false
	}
	return *b
}

// Helper - buildLiveStatus - Builds the right-hand live status card summary from pod status and containers
func buildLiveStatus(pod *corev1.Pod) PodLiveStatusCard {
	var totalRestarts int32 = 0
	waitingReason := ""

	for _, cs := range pod.Status.ContainerStatuses {
		totalRestarts += cs.RestartCount
		if waitingReason == "" && cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			waitingReason = cs.State.Waiting.Reason
		}
	}

	phase := string(pod.Status.Phase)
	if waitingReason != "" {
		phase = waitingReason
	}

	primaryImage := ""
	if len(pod.Spec.Containers) > 0 {
		primaryImage = pod.Spec.Containers[0].Image
	}

	age := ""
	if !pod.CreationTimestamp.IsZero() {
		age = formatRelativeAge(pod.CreationTimestamp.Time)
	}

	return PodLiveStatusCard{
		Phase:    phase,
		Restarts: totalRestarts,
		CPU:      "",
		Memory:   "",
		Age:      age,
		Image:    primaryImage,
	}
}

// Helper - buildMetadata - extracts core pod metadata fields for the left-column Metadata section
func buildMetadata(pod *corev1.Pod) PodMetadataSection {
	controlledBy := ""
	if len(pod.OwnerReferences) > 0 {
		// prefer controller=true if marked, otherwise fall back to first owner reference
		owner := pod.OwnerReferences[0]
		for _, ref := range pod.OwnerReferences {
			if ref.Controller != nil && *ref.Controller == true {
				owner = ref
				break
			}
		}
		controlledBy = fmt.Sprintf("%s/%s", owner.Kind, owner.Name)
	}

	podIP := pod.Status.PodIP
	if podIP == "" && len(pod.Status.PodIPs) > 0 {
		podIP = pod.Status.PodIPs[0].IP
	}

	restartPolicy := ""
	if pod.Spec.RestartPolicy != "" {
		restartPolicy = string(pod.Spec.RestartPolicy)
	}

	qosClass := string(pod.Status.QOSClass)

	return PodMetadataSection{
		Name:           pod.Name,
		Namespace:      pod.Namespace,
		PriorityClass:  pod.Spec.PriorityClassName,
		ServiceAccount: pod.Spec.ServiceAccountName,
		Node:           pod.Spec.NodeName,
		PodIP:          podIP,
		ControlledBy:   controlledBy,
		QoClass:        qosClass,
		RestartPolicy:  restartPolicy,
	}
}

// Helper - formatProbe - Formats a liveness or readiness probe into a compact human readable string
func formatProbe(probe *corev1.Probe) string {
	if probe == nil {
		return ""
	}

	handlerDesc := ""
	if probe.HTTPGet != nil {
		path := probe.HTTPGet.Path
		if path == "" {
			path = "/"
		}
		handlerDesc = fmt.Sprintf("http-get :%s", probe.HTTPGet.Port.String())
	} else if probe.TCPSocket != nil {
		handlerDesc = fmt.Sprintf("tcp-socket :%s", probe.TCPSocket.Port.String())
	} else if probe.Exec != nil {
		handlerDesc = "exec"
	} else if probe.GRPC != nil {
		handlerDesc = fmt.Sprintf("grpc :%d", probe.GRPC.Port)
	}

	if handlerDesc == "" {
		return ""
	}

	delay := probe.InitialDelaySeconds
	timeout := probe.TimeoutSeconds
	period := probe.PeriodSeconds
	failure := probe.FailureThreshold

	return fmt.Sprintf("%s delay=%ds timeout=%ds period=%ds #failure=%d", handlerDesc, delay, timeout, period, failure)
}

// Helper - findPrimaryWaitingReason - finds the first active container waiting reason
func findPrimaryWaitingReason(statuses []corev1.ContainerStatus) string {
	for _, cs := range statuses {
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			return cs.State.Waiting.Reason
		}
	}
	return ""
}
