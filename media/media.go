package media

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"strings"

	"outletbus/model"
)

type Artifact struct {
	Kind            model.ChannelKind `json:"kind"`
	ContentType     string            `json:"content_type"`
	Bytes           []byte            `json:"bytes"`
	Digest          string            `json:"digest"`
	RendererVersion string            `json:"renderer_version"`
}
type Renderer struct{ Version string }

func New(version string) *Renderer {
	if version == "" {
		version = "v1"
	}
	return &Renderer{Version: version}
}
func (r *Renderer) Render(kind model.ChannelKind, p model.Payload) (Artifact, error) {
	var data []byte
	var contentType string
	switch kind {
	case model.ChannelEmail:
		tpl := template.Must(template.New("mail").Parse("<h1>{{.Subject}}</h1><p>{{.Body}}</p>"))
		var b strings.Builder
		if err := tpl.Execute(&b, p); err != nil {
			return Artifact{}, err
		}
		data = []byte(b.String())
		contentType = "text/html; charset=utf-8"
	case model.ChannelWebhook:
		v := map[string]any{"aggregate_key": p.AggregateKey, "version": p.Version, "locale": p.Locale, "title": p.Subject, "text": p.Body, "media": p.Media}
		var err error
		data, err = json.Marshal(v)
		if err != nil {
			return Artifact{}, err
		}
		contentType = "application/json"
	case model.ChannelInbox:
		data = []byte(strings.TrimSpace(p.Subject + "\n" + p.Body))
		contentType = "text/plain; charset=utf-8"
	default:
		return Artifact{}, fmt.Errorf("unsupported media kind %s", kind)
	}
	h := sha256.Sum256(data)
	return Artifact{Kind: kind, ContentType: contentType, Bytes: data, Digest: hex.EncodeToString(h[:]), RendererVersion: r.Version}, nil
}
