package controlplane

import (
	"embed"
	"io/fs"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"example.com/pipelineflow/internal/service"
)

//go:embed static
var staticFS embed.FS

type Server struct {
	router http.Handler
	svc    *service.Service
	now    func() time.Time
}

func New(svc *service.Service, now func() time.Time) (*Server, error) {
	if svc == nil {
		return nil, http.ErrNotSupported
	}
	if now == nil {
		now = time.Now
	}
	server := &Server{svc: svc, now: now}
	router := chi.NewRouter()
	router.Use(requestContext(now))
	router.Get("/healthz", server.health)
	router.Route("/api", func(r chi.Router) {
		r.Get("/health", server.health)
		r.Get("/topics", server.listTopics)
		r.Post("/topics", server.createTopic)
		r.Get("/partitions", server.listPartitions)
		r.Get("/groups", server.listGroups)
		r.Post("/groups", server.registerGroup)
		r.Get("/peers", server.listPeers)
		r.Get("/metrics", server.metrics)
		r.Get("/lag", server.lag)
		r.Get("/snapshot", server.snapshot)
	})
	router.Route("/console", func(r chi.Router) {
		r.Get("/", server.page("static/index.html"))
		r.Get("/topics", server.page("static/topics.html"))
		r.Get("/consumers", server.page("static/consumers.html"))
		r.Get("/brokers", server.page("static/brokers.html"))
	})
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}
	router.Handle("/static/*", http.StripPrefix("/static/", http.FileServer(http.FS(sub))))
	server.router = router
	return server, nil
}

func (s *Server) Handler() http.Handler { return s.router }

func (s *Server) page(name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := staticFS.ReadFile(name)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(data)
	}
}
