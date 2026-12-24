package httpapi

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
)

// The admin page (D71): static files that hold no data and no credential. Everything it shows it asks the
// operator routes for, with the token its user types, so it can do exactly what that token can and no more.
//
// What it shows was written by others (a producer's title, a provider's error) and the token sits beside it in
// the tab, so the page is kept to itself twice: its scripts write text and never markup, and the headers below
// let the browser run nothing but the files served here.

//go:embed console
var consoleFiles embed.FS

// consoleTypes are the files the page is made of. Anything else under console/ is not served.
var consoleTypes = map[string]string{
	".html": "text/html; charset=utf-8",
	".js":   "text/javascript; charset=utf-8",
	".css":  "text/css; charset=utf-8",
}

// consolePolicy lets the page load its own scripts and styles and call its own origin, and nothing else: no
// inline script, no other origin, no frame around it, no form that posts anywhere.
const consolePolicy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; " +
	"frame-ancestors 'none'; base-uri 'none'; form-action 'none'"

func (s *server) consoleRoutes(mux *http.ServeMux) {
	// Relative, so a proxy that mounts the service under a prefix keeps it.
	mux.HandleFunc("GET /admin/ui", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "ui/")
		w.WriteHeader(http.StatusMovedPermanently)
	})
	mux.HandleFunc("GET /admin/ui/{file...}", consoleFile)
}

// consoleFile serves one file of the page. The embedded file system refuses a name that would leave it.
func consoleFile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("file")
	if name == "" {
		name = "index.html"
	}
	contentType, known := consoleTypes[path.Ext(name)]
	body, err := fs.ReadFile(consoleFiles, "console/"+name)
	if !known || err != nil {
		http.NotFound(w, r)
		return
	}
	h := w.Header()
	h.Set("Content-Type", contentType)
	h.Set("Content-Security-Policy", consolePolicy)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
	// Asked again each time: after an upgrade a tab never runs an old script against new routes.
	h.Set("Cache-Control", "no-cache")
	_, _ = w.Write(body) //nolint:gosec // G705: a file built into the binary; the request only picks which
}
