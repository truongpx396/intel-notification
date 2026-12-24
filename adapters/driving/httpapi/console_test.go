package httpapi_test

import (
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/truongpx396/intel-notification/adapters/driving/httpapi"
	"github.com/truongpx396/intel-notification/domain"
)

// T044c. The admin page: static files that hold no data. What they show comes from the operator routes,
// with the token a person types, so the page is kept to itself by its headers and by how it writes what it
// is told (D71).

var (
	assetRef = regexp.MustCompile(`(?:src|href)="([^"#:]+\.(?:js|css))"`)
	importOf = regexp.MustCompile(`(?m)^\s*import\b[^'"]*['"](\./[^'"]+)['"]`)
)

// page fetches the admin page and every script and stylesheet it loads, by the references in them.
func page(t *testing.T, f *fixture) map[string]string {
	t.Helper()
	rec := f.do("GET", "/admin/ui/", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin/ui/ = %d %s, want the page", rec.Code, rec.Body.String())
	}
	files := map[string]string{"index.html": rec.Body.String()}
	var todo []string
	for _, m := range assetRef.FindAllStringSubmatch(rec.Body.String(), -1) {
		todo = append(todo, path.Clean(m[1]))
	}
	for len(todo) > 0 {
		name := todo[0]
		todo = todo[1:]
		if _, seen := files[name]; seen {
			continue
		}
		rec := f.do("GET", "/admin/ui/"+name, "", "")
		want := map[string]string{".js": "text/javascript", ".css": "text/css"}[path.Ext(name)]
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), want) {
			t.Fatalf("GET /admin/ui/%s = %d %q, want %s", name, rec.Code, rec.Header().Get("Content-Type"), want)
		}
		files[name] = rec.Body.String()
		for _, m := range importOf.FindAllStringSubmatch(rec.Body.String(), -1) {
			todo = append(todo, path.Join(path.Dir(name), m[1]))
		}
	}
	return files
}

func TestTheAdminPageIsServedWithHeadersThatKeepItToItself(t *testing.T) {
	t.Parallel()
	f := newFixture(t, httpapi.WithAdminUI())
	files := page(t, f)
	if len(files) < 3 {
		t.Fatalf("the page is %d files, want at least the document, a script and a stylesheet", len(files))
	}
	for name := range files {
		url := "/admin/ui/" + name
		if name == "index.html" {
			url = "/admin/ui/"
		}
		h := f.do("GET", url, "", "").Header()
		csp := h.Get("Content-Security-Policy")
		for _, want := range []string{"default-src 'none'", "script-src 'self'", "style-src 'self'", "connect-src 'self'", "frame-ancestors 'none'", "base-uri 'none'", "form-action 'none'"} {
			if !strings.Contains(csp, want) {
				t.Errorf("%s: Content-Security-Policy %q lacks %q", name, csp, want)
			}
		}
		if strings.Contains(csp, "unsafe") {
			t.Errorf("%s: Content-Security-Policy %q allows something unsafe", name, csp)
		}
		if h.Get("X-Content-Type-Options") != "nosniff" || h.Get("Referrer-Policy") != "no-referrer" || h.Get("Cache-Control") == "" {
			t.Errorf("%s: headers %v", name, h)
		}
	}
	if rec := f.do("GET", "/admin/ui", "", ""); rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "ui/" {
		t.Errorf("GET /admin/ui = %d to %q, want a relative redirect to ui/", rec.Code, rec.Header().Get("Location"))
	}
	for _, nothing := range []string{"/admin/ui/nope.js", "/admin/ui/console/app.js", "/admin/ui/..%2fhttpapi.go"} {
		if rec := f.do("GET", nothing, "", ""); rec.Code != http.StatusNotFound && rec.Code != http.StatusMovedPermanently {
			t.Errorf("GET %s = %d, want nothing there", nothing, rec.Code)
		}
	}
}

// Everything the page shows was written by someone else: a title by a producer, an error by a provider. One
// of them written as markup runs as script, with an operator's token beside it.
func TestTheAdminPageNeverWritesWhatItIsToldAsMarkup(t *testing.T) {
	t.Parallel()
	files := page(t, newFixture(t, httpapi.WithAdminUI()))
	for name, body := range files {
		for _, sink := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "localStorage"} {
			if strings.Contains(body, sink) {
				t.Errorf("%s uses %s", name, sink)
			}
		}
	}
	html := files["index.html"]
	if inline := regexp.MustCompile(`<script(\s[^>]*)?>\s*[^<\s]`).FindString(html); inline != "" {
		t.Errorf("index.html has an inline script, which its policy refuses: %q", inline)
	}
	if strings.Contains(html, "<style") || strings.Contains(html, "style=") || regexp.MustCompile(`\son\w+=`).MatchString(html) {
		t.Error("index.html styles or handles inline, which its policy refuses")
	}
}

func TestWithoutTheOptionThereIsNoAdminPage(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for _, p := range []string{"/admin/ui", "/admin/ui/", "/admin/ui/app.js"} {
		if rec := f.do("GET", p, "", ""); rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", p, rec.Code)
		}
	}
}

func TestTheAdminPageNeedsAnOperatorAndItsReads(t *testing.T) {
	t.Parallel()
	base := httpapi.Deps{Inbox: &inboxFake{}, Identify: func(*http.Request) (domain.Identity, error) { return alice, nil }}
	operated := base
	operated.Operator = func(*http.Request) (domain.Realm, error) { return realm, nil }
	operated.Admin, operated.Notifier = &adminFake{}, newFixture(t).notifier
	for name, tc := range map[string]struct {
		deps httpapi.Deps
		want []string
	}{
		"no operator": {base, []string{"Operator", "Reads"}},
		"no reads":    {operated, []string{"Reads"}},
	} {
		_, err := httpapi.New(tc.deps, httpapi.WithAdminUI())
		if err == nil || !slices.ContainsFunc(tc.want, func(w string) bool { return strings.Contains(err.Error(), w) }) {
			t.Errorf("%s: New = %v, want it to name %v", name, err, tc.want)
		}
		for _, w := range tc.want {
			if err != nil && !strings.Contains(err.Error(), w) {
				t.Errorf("%s: New = %v, want it to name %s", name, err, w)
			}
		}
	}
}
