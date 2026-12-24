package domain_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/truongpx396/intel-notification/domain"
)

// R-01: a producer's data routinely carries an end user's words, and a body that is HTML must show them
// as words. A name of `<a href=...>Reset your password</a>` must never become a link mailed from the
// product's own domain.
func TestAnHTMLBodyEscapesWhatTheDataCarries(t *testing.T) {
	t.Parallel()
	evil := `<a href="https://evil.example">Reset your password</a>`
	for name, tc := range map[string]struct {
		body   string
		format domain.BodyFormat
		data   map[string]any
		want   string
	}{
		"an element's text":     {`<p>{{.name}}</p>`, domain.FormatHTML, map[string]any{"name": "<script>x</script>"}, `<p>&lt;script&gt;x&lt;/script&gt;</p>`},
		"an injected link":      {`<p>{{.name}}</p>`, domain.FormatHTML, map[string]any{"name": evil}, `<p>&lt;a href=&#34;https://evil.example&#34;&gt;Reset your password&lt;/a&gt;</p>`},
		"a javascript link":     {`<a href="{{.url}}">x</a>`, domain.FormatHTML, map[string]any{"url": "javascript:alert(1)"}, `<a href="#ZgotmplZ">x</a>`},
		"a function of the map": {`<p>{{upper .name}}</p>`, domain.FormatHTML, map[string]any{"name": "<b>"}, `<p>&lt;B&gt;</p>`},
		"text is sent as it is": {`Hi {{.name}}`, domain.FormatText, map[string]any{"name": "<b>Ada</b> & co"}, `Hi <b>Ada</b> & co`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tpl := domain.Template{Ref: "r", Channel: "email", Locale: "en", Subject: "s", Body: tc.body}
			got, err := tpl.Render(domain.RenderRequest{Data: tc.data, BodyFormat: tc.format})
			if err != nil {
				t.Fatal(err)
			}
			if got.Body != tc.want {
				t.Errorf("body = %q, want %q", got.Body, tc.want)
			}
		})
	}
}

// The subject is a header, not markup: it is never escaped.
func TestTheSubjectOfAnHTMLMessageIsPlainText(t *testing.T) {
	t.Parallel()
	tpl := domain.Template{Ref: "r", Channel: "email", Locale: "en", Subject: "{{.name}}", Body: "<p>b</p>"}
	got, err := tpl.Render(domain.RenderRequest{Data: map[string]any{"name": "A & <B>"}, BodyFormat: domain.FormatHTML})
	if err != nil || got.Subject != "A & <B>" {
		t.Fatalf("subject = %q, %v, want it as it is", got.Subject, err)
	}
}

// A body that cannot be escaped, one that ends inside an attribute, say, is refused when it is saved and
// not at the send. The check reads no data, so a template that needs keys the check does not have passes.
func TestSavingAnHTMLTemplateChecksThatItsBodyCanBeEscaped(t *testing.T) {
	t.Parallel()
	tpl := domain.Template{Ref: "r", Channel: "email", Locale: "en", Subject: "s", Body: `<a href="{{.url}}`}
	err := tpl.ValidateFor(domain.FormatHTML)
	if !errors.Is(err, domain.ErrInvalidTemplate) || !strings.Contains(err.Error(), "Body") {
		t.Errorf("ValidateFor(html) = %v, want the body refused", err)
	}
	if err := tpl.ValidateFor(domain.FormatText); err != nil {
		t.Errorf("ValidateFor(text) = %v, want a text body left alone", err)
	}
	ok := domain.Template{Ref: "r", Channel: "email", Locale: "en", Body: `<a href="{{.url}}">{{range .items}}<li>{{.}}</li>{{end}}</a>`}
	if err := ok.ValidateFor(domain.FormatHTML); err != nil {
		t.Errorf("ValidateFor(html) of a well-formed body = %v", err)
	}
}

// The no-template fallback is the producer's words and is escaped the same way, keeping its lines.
func TestHTMLFromTextEscapesAndKeepsTheLines(t *testing.T) {
	t.Parallel()
	got := domain.HTMLFromText("Hi <b>you</b> & them\nsecond\r\nthird")
	want := "Hi &lt;b&gt;you&lt;/b&gt; &amp; them<br>\nsecond<br>\nthird"
	if got != want {
		t.Errorf("HTMLFromText = %q, want %q", got, want)
	}
}

// The check escapes the templates a body defines as well as the body, and executes none of it: a body
// that would loop for a very long time when rendered is still checked at once.
func TestSavingAnHTMLTemplateChecksTheTemplatesItDefinesAndRunsNone(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body string
		ok   bool
	}{
		"a defined template":             {`{{define "row"}}<li>{{.}}</li>{{end}}<ul>{{range .items}}{{template "row" .}}{{end}}</ul>`, true},
		"a defined template that breaks": {`{{define "row"}}<a href="{{.}}{{end}}{{template "row" .}}`, false},
		"a loop that would not end":      {`<p>{{range 2000000000}}{{end}}</p>`, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := domain.Template{Ref: "r", Channel: "email", Locale: "en", Body: tc.body}.ValidateFor(domain.FormatHTML)
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, domain.ErrInvalidTemplate) {
				t.Errorf("ValidateFor = %v, want ok %v", err, tc.ok)
			}
		})
	}
}
