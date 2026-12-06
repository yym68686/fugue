package api

import (
	"net/http"

	"fugue/internal/auth"
)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.registerOpenAPIRoutes(mux)
	s.registerGeneratedRoutes(mux)
	proxy := s.appProxy
	if proxy == nil {
		proxy = s.newApplicationProxy(nil)
	}

	return loggingMiddleware(s.log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if proxy.Handle(w, r) {
			return
		}

		timedRequest, recorder := withServerTiming(r)
		timedWriter := newServerTimingResponseWriter(w, recorder)
		ctx := auth.WithAPIRejectionObserver(timedRequest.Context(), s.auditFilesystemAuthorizationDenial)
		mux.ServeHTTP(timedWriter, timedRequest.WithContext(ctx))
	}))
}
