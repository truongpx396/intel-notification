//go:build integration

package postgres

import (
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/pgtest"
)

// BenchmarkTemplateRender is one delivery's render of an HTML email with structured data (R-19), asking the
// database which version is active at every render, and keeping it for a TTL.
func BenchmarkTemplateRender(b *testing.B) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"asking every time", nil},
		{"within the TTL", []Option{WithTemplateTTL(time.Hour)}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db := pgtest.New(b)
			templates := NewTemplates(db.Owner, tc.opts...)
			tpl, err := templates.PutTemplate(b.Context(), "aisat", domain.Template{Ref: "invoice", Channel: "email", Locale: "en",
				Subject: "Invoice {{ .number }} is overdue",
				Body:    `<p>Hello {{ .name }},</p><p>Invoice <b>{{ .number }}</b> for {{ printf "%.2f" .amount }} is overdue.</p><p><a href="{{ .url }}">Pay it</a></p>`,
				Data:    map[string]any{"title": "Invoice {{ .number }}", "actions": []any{map[string]any{"href": "{{ .url }}"}}}})
			if err == nil {
				_, err = templates.ActivateTemplate(b.Context(), "aisat", domain.TemplateVersion{Ref: "invoice", Channel: "email", Locale: "en", Version: tpl.Version})
			}
			if err != nil {
				b.Fatal(err)
			}
			req := domain.RenderRequest{Realm: "aisat", Topic: "invoice", Channel: "email", Locale: "en-GB", BodyFormat: domain.FormatHTML,
				Data: map[string]any{"name": "Ada", "number": "INV-42", "amount": 1250.0, "url": "https://example.test/i/42"}}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := templates.Render(b.Context(), req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
