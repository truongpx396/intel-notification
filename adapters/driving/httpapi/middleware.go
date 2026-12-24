package httpapi

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// unmatched is the route of a request no route of the surface took: a label of its own, so a caller
// cannot grow the series with the paths it tries.
const unmatched = "unmatched"

// statusRecorder remembers the status a handler answered with. It passes a flush through, so the live
// stream goes on flushing, and Unwrap lets http.ResponseController reach the connection's writer.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush implements http.Flusher, which the stream asks for.
func (r *statusRecorder) Flush() {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	_ = http.NewResponseController(r.ResponseWriter).Flush()
}

// observe counts and times each request the mux answers.
func (s *server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		defer func() { s.record(r, rec.status, time.Since(start)) }()
		next.ServeHTTP(rec, r)
	})
}

// record reports one answered request. The mux sets r.Pattern on the request it was given, such as
// "GET /notifications/{id}/read".
func (s *server) record(r *http.Request, status int, took time.Duration) {
	if s.metrics == nil {
		return
	}
	if status == 0 {
		status = http.StatusOK // nothing was written, which net/http answers as 200
	}
	labels := map[string]string{domain.LabelRoute: routeOf(r), domain.LabelMethod: methodOf(r.Method), domain.LabelCode: strconv.Itoa(status)}
	s.metrics.Inc(domain.MetricHTTPRequests, labels)
	if timed, ok := s.metrics.(ports.TimedMetrics); ok {
		timed.Observe(domain.MetricHTTPDuration, took, labels)
	}
}

// routeOf is the path of the route that took r, without its method.
func routeOf(r *http.Request) string {
	if r.Pattern == "" {
		return unmatched
	}
	if _, path, ok := strings.Cut(r.Pattern, " "); ok {
		return path
	}
	return r.Pattern
}

// methodOf is the request's method when it is one of HTTP's, and "other" otherwise.
func methodOf(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method
	}
	return "other"
}
