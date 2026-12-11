package api

import (
	"embed"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/phanivarun05/kubeclusterflow/internal/localcache"
	"github.com/phanivarun05/kubeclusterflow/internal/logger"
)

//go:embed all:ui/dist
var frontendDist embed.FS

type Server struct {
	router     *http.ServeMux
	cacheStore *localcache.MemoryCacheStore
	sseBroker  *SSEBroker
}

// NewServer initializes the server and attaches dependencies.
func NewServer(cacheStore *localcache.MemoryCacheStore, sseBroker *SSEBroker) *Server {
	mux := http.NewServeMux()

	server := &Server{
		router:     mux,
		cacheStore: cacheStore,
		sseBroker:  sseBroker,
	}

	server.SetupRoutes()

	return server
}

// SetupRoutes registers API, health, and embedded SPA routes.
func (s *Server) SetupRoutes() {
	// REST Snapshot Endpoint: Returns all classified pods.
	s.router.HandleFunc("GET /api/pods", func(w http.ResponseWriter, r *http.Request) {
		HandleGetPodsSnapshot(w, r, s.cacheStore)
	})

	// Real-time SSE stream Endpoint: Streams live pod changes to web browser.
	s.router.HandleFunc("GET /api/stream", func(w http.ResponseWriter, r *http.Request) {
		HandleSSEStream(w, r, s.sseBroker)
	})

	// Streams Contexts
	s.router.HandleFunc("GET /api/contexts", HandleGetContexts)

	// Streams Namespaces for a given context
	s.router.HandleFunc("GET /api/namespaces", HandleGetNamespaces)

	// Streams Helm Releases for a given context and namespace
	s.router.HandleFunc("GET /api/releases", HandleGetHelmReleases)

	// Detailed Inspection Endpoints
	s.router.HandleFunc("GET /api/pods/{name}", HandlePodDetails)
	s.router.HandleFunc("GET /api/releases/{name}", HandleHelmReleaseDetails)

	// Kubernetes Liveness and Readiness
	s.router.HandleFunc("GET /healthz", HandleHealthz)
	s.router.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		HandleReadyz(w, r, s.cacheStore)
	})

	// Static Frontend UI Serving via go:embed
	subFS, err := fs.Sub(frontendDist, "ui/dist")
	if err != nil || hasNoFiles(subFS) {
		s.router.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<h2>KubeClusterFlow Backend Running</h2><p>Frontend UI not built yet. Access API endpoints at <a href="/api/pods">/api/pods</a> or <a href="/api/stream">/api/stream</a>.</p>`))
		})
		return
	}

	fileServer := http.FileServer(http.FS(subFS))
	embeddedIndex, hasIndexHTML := readEmbeddedIndex(subFS)

	s.router.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			http.NotFound(w, r)
			return
		}

		cleanPath := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
		if cleanPath != "" && fileExists(subFS, cleanPath) {
			fileServer.ServeHTTP(w, r)
			return
		}

		if hasIndexHTML {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(embeddedIndex)
			return
		}

		http.NotFound(w, r)
	})
}

// hasNoFiles checks whether the embedded filesystem root has no entries.
func hasNoFiles(fsys fs.FS) bool {
	entries, err := fs.ReadDir(fsys, ".")
	return err != nil || len(entries) == 0
}

func fileExists(fsys fs.FS, name string) bool {
	info, err := fs.Stat(fsys, name)
	return err == nil && !info.IsDir()
}

func readEmbeddedIndex(fsys fs.FS) ([]byte, bool) {
	if !fileExists(fsys, "index.html") {
		return nil, false
	}
	data, err := fs.ReadFile(fsys, "index.html")
	if err != nil {
		return nil, false
	}
	return data, true
}

// Start runs the HTTP server on the given address (e.g. ":8200").
func (s *Server) Start(port string) error {
	logger.InitLogger(slog.LevelInfo)
	slog.Info("Starting Real-Time Dashboard Server on port",
		slog.String("port", port),
	)

	err := http.ListenAndServe(port, LoggingMiddleWare(s.router))
	if err != nil {
		return fmt.Errorf("server failed: %w", err)
	}

	return nil
}

// LoggingMiddleWare logs HTTP requests with timing.
func LoggingMiddleWare(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		next.ServeHTTP(w, r)

		duration := time.Since(start)

		slog.Info("handled HTTP request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("remote_addr", r.RemoteAddr),
			slog.Duration("duration", duration),
		)
	})
}
