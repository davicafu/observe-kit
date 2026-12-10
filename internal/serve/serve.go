// Package serve runs the HTTP servers of a reference service.
package serve

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

// Run serves one handler per address until ctx is cancelled or one server fails.
func Run(ctx context.Context, log *slog.Logger, handlers map[string]http.Handler) error {
	errc := make(chan error, len(handlers))
	servers := make([]*http.Server, 0, len(handlers))
	for addr, h := range handlers {
		srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, srv)
		go func() {
			log.Info("listening", "addr", addr)
			if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shutdownCtx)
	}
	return err
}
