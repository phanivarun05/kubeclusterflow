package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/phanivarun05/kubeclusterflow/internal/helm"
	"k8s.io/apimachinery/pkg/api/errors"

	//"github.com/phanivarun05/kubeclusterflow/internal/logger"
	"github.com/phanivarun05/kubeclusterflow/internal/k8s"
	"github.com/phanivarun05/kubeclusterflow/internal/lineage"
	"github.com/phanivarun05/kubeclusterflow/internal/localcache"
)

// Helper func to get query params
func GET_QUERY_PARAM(r *http.Request, key string) string {
	return r.URL.Query().Get(key)
}

// when browser first loads the dashboard, it fetches full initial snapshot of all classified pods
func HandleGetPodsSnapshot(w http.ResponseWriter, r *http.Request, cacheStore *localcache.MemoryCacheStore) {

	// set headers for json response
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	targetContext := GET_QUERY_PARAM(r, "context")
	targetNamespace := GET_QUERY_PARAM(r, "namespace")

	if targetContext == "" {
		http.Error(w, "Missing 'context' query parameter", http.StatusBadRequest)
	}

	// retrieve all classified pods instantly from memory cache
	Pods := cacheStore.ListByNamespace(targetContext, targetNamespace)

	// encode struct slice directly to json response stream
	encoder := json.NewEncoder(w)
	err := encoder.Encode(Pods)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// Handle SSE stream, opens a long-lived http connection, registers clients to SSEBroker and flush real time events down to browser.
func HandleSSEStream(w http.ResponseWriter, r *http.Request, broker *SSEBroker) {

	// verify response writer support HTTP flushing
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	// set strict headers for server-sent events (SSE).
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// create a new client registration
	client := &SSEClient{
		channel: make(chan lineage.PodLineageInfo, 10),
	}
	broker.register <- client

	// ensure client unregisters when http request context drops
	defer func() {
		broker.unregister <- client
	}()

	clientCtx := r.Context()

	// infinite streaming loop listening events or disconnects
	for {
		select {
		case <-clientCtx.Done():
			// browser closed or cancelled
			return

		case eventData := <-client.channel:
			jsonData, _ := json.Marshal(eventData)
			w.Write([]byte("data: " + string(jsonData) + "\n\n"))

			// flush tcp buffer immediately down wire
			flusher.Flush()
		}
	}
}

// Handle Get Contexts - Returns a list of all available Kubernetes contexts/clusters
func HandleGetContexts(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Call K8s helper to list contexts
	contexts, err := k8s.ListAllContexts()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	encoder := json.NewEncoder(w)
	err = encoder.Encode(contexts)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// HandleGetNamespaces- Returns Namespaces available in  a specific cluster context
func HandleGetNamespaces(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// extract query params
	targetContext := GET_QUERY_PARAM(r, "context")
	if targetContext == "" {
		http.Error(w, "Missing 'context' query parameter", http.StatusBadRequest)
		return
	}

	// Fetch live namespaces
	namespaces, err := k8s.ListNamespacesForContext(targetContext)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	encoder := json.NewEncoder(w)
	err = encoder.Encode(namespaces)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// HandleGetHelmReleases - Lists deployed helm releases for the selected context and namespace
func HandleGetHelmReleases(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	targetContext := GET_QUERY_PARAM(r, "context")
	targetNamespace := GET_QUERY_PARAM(r, "namespace")

	if targetContext == "" {
		http.Error(w, "Missing 'context' query parameter", http.StatusBadRequest)
		return
	}

	// Initialize Helm client for the specified context and namespace
	helmClient, err := helm.NewHelmClient(targetContext, targetNamespace)
	if err != nil {
		http.Error(w, "Failed to initialize Helm client: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// List Helm releases
	releases, err := helmClient.ListDeployedReleases()
	if err != nil {
		http.Error(w, "Failed to list Helm releases: "+err.Error(), http.StatusInternalServerError)
		return
	}

	encoder := json.NewEncoder(w)
	err = encoder.Encode(releases)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// HandleHealthz (Live Probe) - Return 200 OK as long as web server is alive
func HandleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status": "alive"}`))
}

// HandleReadyz (Readiness Probe) - Verifies backend dependencies are initialized to serve
func HandleReadyz(w http.ResponseWriter, r *http.Request, cacheStore *localcache.MemoryCacheStore) {
	w.Header().Set("Content-Type", "application/json")

	// Check if memory cache is inintialized
	if cacheStore == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"status": "not ready", "reason": "cache store uninitialized"}`))
		return
	}

	// Optional
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status": "ready"}`))
}

type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
}

func JSONError(w http.ResponseWriter, err string, message string, code int) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)

	resp := ErrorResponse{
		Error:   err,
		Message: message,
	}
	json.NewEncoder(w).Encode(resp)
}

// WRITE_JSON encodes any payload (struct, map, slice) as JSON with the given status code
func WRITE_JSON(w http.ResponseWriter, status int, detail any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)

	if detail != nil {
		_ = json.NewEncoder(w).Encode(detail)
	}
}

// HandlePodDetails - Returns detailed pod inspection data
func HandlePodDetails(w http.ResponseWriter, r *http.Request) {
	clusterContext := strings.TrimSpace(r.URL.Query().Get("context"))
	namespace := strings.TrimSpace(r.URL.Query().Get("namespace"))
	podName := strings.TrimSpace(r.PathValue("name"))

	if clusterContext == "" || namespace == "" || podName == "" {
		JSONError(w, "HttpStatusBadRequest", "context, namespace, and pod name are required", 400)
		return
	}

	// Bound cluster API call with a request timeout derived from r.Context()
	reqCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	detail, err := k8s.GetPodDetails(reqCtx, clusterContext, namespace, podName)
	if err != nil {
		slog.Error("failed to fetch pod details",
			slog.String("context", clusterContext),
			slog.String("namespace", namespace),
			slog.String("pod", podName),
			slog.String("error", err.Error()),
		)
		if errors.IsNotFound(err) {
			JSONError(w, "HttpNotFound", "pod not found", 404)
			return
		}
		JSONError(w, "HttpBadGateway", "failed to retrive pod details", 502)
		return
	}
	WRITE_JSON(w, 200, detail)
}

// HelmReleaseDetails - Returns detailed Helm Release inspection data
func HandleHelmReleaseDetails(w http.ResponseWriter, r *http.Request) {
	clusterContext := strings.TrimSpace(r.URL.Query().Get("context"))
	namespace := strings.TrimSpace(r.URL.Query().Get("namespace"))
	releaseName := strings.TrimSpace(r.PathValue("name"))

	if clusterContext == "" || namespace == "" || releaseName == "" {
		JSONError(w, "HttpBadRequest", "context, namespace, and release name are required", 400)
		return
	}

	reqCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	detail, err := helm.GetReleaseDetails(reqCtx, clusterContext, namespace, releaseName)
	if err != nil {
		slog.Error("failed to fetch Helm release details",
			slog.String("context", clusterContext),
			slog.String("namespace", namespace),
			slog.String("release", releaseName),
			slog.String("error", err.Error()),
		)

		if errors.IsNotFound(err) {
			JSONError(w, "HttpNotFound", "helm releases not found", 404)
			return
		}
		JSONError(w, "HttpBadGateway", "failed to retrive helm release details", 502)
		return
	}
	WRITE_JSON(w, 200, detail)
}
