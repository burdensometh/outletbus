package media_test

import (
	"bytes"
	"outletbus/media"
	"outletbus/model"
	"testing"
)

func TestChannelArtifactsDifferButStayDeterministic(t *testing.T) {
	r := media.New("v1")
	p := model.Payload{AggregateKey: "a", Version: 2, Locale: "en", Subject: "Title", Body: "Body"}
	mail, _ := r.Render(model.ChannelEmail, p)
	hook, _ := r.Render(model.ChannelWebhook, p)
	mail2, _ := r.Render(model.ChannelEmail, p)
	if bytes.Equal(mail.Bytes, hook.Bytes) || mail.Digest != mail2.Digest {
		t.Fatal("artifact derivation is not channel-specific and deterministic")
	}
}
