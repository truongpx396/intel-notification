package domain_test

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/truongpx396/intel-notification/domain"
)

// R-19: a template parsed once renders exactly what Render renders, for either body format and for a digest,
// and what one render is given never reaches another.
func TestACompiledTemplateRendersAsRenderDoes(t *testing.T) {
	t.Parallel()
	structured := map[string]any{"blocks": []any{map[string]any{"text": "Due: {{ .number }}", "n": 2.0}}, "static": "kept"}
	for name, tc := range map[string]struct {
		tpl  domain.Template
		reqs []domain.RenderRequest
	}{
		"text, with structured data": {
			tpl: domain.Template{Ref: "r", Channel: "slack", Locale: "en", Version: 3, Subject: "Invoice {{ .number }}", Body: `Pay {{ upper .currency }} {{ .number }}`, Data: structured},
			reqs: []domain.RenderRequest{
				{Data: map[string]any{"number": "INV-1", "currency": "eur"}},
				{Data: map[string]any{"number": "INV-2", "currency": "usd"}},
			},
		},
		"html escapes what the data carries": {
			tpl:  domain.Template{Ref: "r", Channel: "email", Locale: "en", Version: 1, Subject: "{{ .name }}", Body: `<p title="{{ .name }}">{{ .name }}</p>`},
			reqs: []domain.RenderRequest{{BodyFormat: domain.FormatHTML, Data: map[string]any{"name": `<b>"A" & B</b>`}}},
		},
		"a digest": {
			tpl:  domain.Template{Ref: "r", Channel: "email", Locale: "en", Version: 1, Subject: "{{ len .digest }} invoices", Body: `{{ range .digest }}{{ .data.number }};{{ end }}`},
			reqs: []domain.RenderRequest{{BodyFormat: domain.FormatHTML, Digest: []domain.Notification{{Data: map[string]any{"number": "A"}}, {Data: map[string]any{"number": "<B>"}}}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			compiled, err := tc.tpl.Compile(tc.reqs[0].BodyFormat)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			var got []domain.RenderedContent
			for _, req := range tc.reqs {
				c, err := compiled.Render(req)
				if err != nil {
					t.Fatalf("the compiled Render: %v", err)
				}
				got = append(got, c)
			}
			// Compared once every render is done: a later one must not have changed an earlier one.
			for i, req := range tc.reqs {
				want, err := tc.tpl.Render(req)
				if err != nil {
					t.Fatalf("Render: %v", err)
				}
				if !reflect.DeepEqual(got[i], want) {
					t.Errorf("render %d: compiled = %#v, Render = %#v", i, got[i], want)
				}
			}
		})
	}
}

// R-19: one compiled template is rendered by every delivery at once.
func TestACompiledTemplateRendersConcurrently(t *testing.T) {
	t.Parallel()
	compiled, err := domain.Template{Ref: "r", Channel: "email", Locale: "en", Subject: "{{ .n }}", Body: "<i>{{ .n }}</i>",
		Data: map[string]any{"k": "{{ .n }}"}}.Compile(domain.FormatHTML)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			n := fmt.Sprint(i)
			got, err := compiled.Render(domain.RenderRequest{BodyFormat: domain.FormatHTML, Data: map[string]any{"n": n}})
			if err != nil || got.Subject != n || got.Body != "<i>"+n+"</i>" || got.Data["k"] != n {
				t.Errorf("render %s = %+v, %v", n, got, err)
			}
		})
	}
	wg.Wait()
}

// A template that does not parse is refused when it is compiled, as it is when it is rendered.
func TestCompileRefusesATemplateThatWouldNotRender(t *testing.T) {
	t.Parallel()
	for name, tpl := range map[string]domain.Template{
		"subject": {Subject: "{{ call .x }}"},
		"body":    {Body: "{{"},
		"data":    {Body: "b", Data: map[string]any{"k": []any{"{{ env }}"}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := tpl.Compile(domain.FormatHTML); !errors.Is(err, domain.ErrInvalidTemplate) {
				t.Errorf("Compile = %v, want ErrInvalidTemplate", err)
			}
		})
	}
}
