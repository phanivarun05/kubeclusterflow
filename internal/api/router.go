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

// constructor: Initializes the server and attatch dependencies
func NewServer(cacheStore *localcache.MemoryCacheStore, sseBroker *SSEBroker) *Server {
	mux := http.NewServeMux()

	server := &Server{
		router:     mux,
		cacheStore: cacheStore,
		sseBroker:  sseBroker,
	}

	// register all application routes
	server.SetupRoutes()

	return server
}

// Setting up Routes
func (s *Server) SetupRoutes() {

	// REST Snapshot Endpoint: Returns all classified pods.
	s.router.HandleFunc("GET /api/pods", func(w http.ResponseWriter, r *http.Request) {
		HandleGetPodsSnapshot(w, r, s.cacheStore)
	})

	// Real time SSE stream Endpoint: Streams live pod changes to web browser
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

	// Static Frontend UI Serving
	// Using Go's embed package to serve compiled react/vite dashboard build
	// Static Frontend UI Serving
	// Using Go's embed package to serve compiled react/vite dashboard build
	subFS, err := fs.Sub(frontendDist, "ui/dist")
	if err != nil || hasNoFiles(subFS) {
		s.router.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write([]byte(`<h2>KubeClusterFlow Backend Running 🚀</h2><p>Frontend UI not built yet. Access API endpoints at <a href="/api/pods">/api/pods</a> or <a href="/api/stream">/api/stream</a>.</p>`))
		})
	} else {
		fileServer := http.FileServer(http.FS(subFS))
		entryJS, entryCSS := findFrontendEntryAssets(subFS)
		indexHTML := buildEmbeddedIndexHTML(entryJS, entryCSS)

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

			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write([]byte(indexHTML))
		})
	}
}

// helper to check if embeded FS subfolder is empty
func hasNoFiles(fsys fs.FS) bool {
	entries, err := fs.ReadDir(fsys, ".")
	return err != nil || len(entries) == 0
}

// Start the server
func (s *Server) Start(port string) error {
	logger.InitLogger(slog.LevelInfo)
	slog.Info("Starting Real-Time Dashboard Server on port",
		slog.String("port", port),
	)

	// Listen and serve using our configured router multiplexer
	err := http.ListenAndServe(port, s.router)
	if err != nil {
		return fmt.Errorf("server failed: %w", err)
	}

	return nil
}

// Structured logging
func LoggingMiddleWare(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		logger.InitLogger(slog.LevelInfo)

		// call next handler
		next.ServeHTTP(w, r)

		duraration := time.Since(start)

		slog.Info("handled HTTP request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("remote_addr", r.RemoteAddr),
			slog.Duration("duration", duraration),
		)
	})
}

func fileExists(fsys fs.FS, name string) bool {
	info, err := fs.Stat(fsys, name)
	return err == nil && !info.IsDir()
}

func findFrontendEntryAssets(fsys fs.FS) (jsPath string, cssPath string) {
	entries, err := fs.ReadDir(fsys, "assets")
	if err != nil {
		return "", ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, "index-") && strings.HasSuffix(name, ".js") {
			jsPath = "/assets/" + name
		} else if strings.HasPrefix(name, "styles-") && strings.HasSuffix(name, ".css") {
			cssPath = "/assets/" + name
		}
	}
	return jsPath, cssPath
}

func buildEmbeddedIndexHTML(entryJS, entryCSS string) string {
	var headTags strings.Builder
	headTags.WriteString(`<meta charset="UTF-8" />`)
	headTags.WriteString(`<meta name="viewport" content="width=device-width, initial-scale=1.0" />`)
	headTags.WriteString(`<title>Kubeclusterflow — Live Pod & Helm Release Streams</title>`)
	headTags.WriteString(`<link rel="icon" href="/favicon.png" />`)
	if entryCSS != "" {
		headTags.WriteString(fmt.Sprintf(`<link rel="stylesheet" href="%s" />`, entryCSS))
	}

	var bodyTags strings.Builder
	bodyTags.WriteString(`<div id="root"></div>`)
	if entryJS != "" {
		bodyTags.WriteString(fmt.Sprintf(`<script type="module" src="%s"></script>`, entryJS))
	}

	return fmt.Sprintf("<!doctype html>\n<html lang=\"en\">\n<head>%s</head>\n<body>%s</body>\n</html>\n", headTags.String(), bodyTags.String())
}
