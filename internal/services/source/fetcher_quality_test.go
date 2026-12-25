package source

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

type captureQualityInvoker struct {
	body []byte
}

func (c *captureQualityInvoker) InvokeHTTP(_ context.Context, _, _, _ string, _ interface{}, body []byte) (int, map[string]string, []byte, error) {
	c.body = append([]byte(nil), body...)
	return http.StatusOK, nil, []byte(`{"url":"https://example.invalid/audio.mp3"}`), nil
}

func TestResolveURLForwardsSourceQuality(t *testing.T) {
	inv := &captureQualityInvoker{}
	f := NewSourceFetcher(FetcherOpts{PluginInvoker: inv})
	song := &SongInfo{ID: 1, Title: "t", Artist: "a", Duration: 30}
	if _, err := f.ResolveURL(WithSourceQuality(context.Background(), "flac"), "lxmusic", `{}`, song, true); err != nil {
		t.Fatalf("ResolveURL: %v", err)
	}
	var req map[string]any
	if err := json.Unmarshal(inv.body, &req); err != nil {
		t.Fatalf("decode request: %v", err)
	}
	if req["quality"] != "flac" {
		t.Fatalf("request quality=%v want flac", req["quality"])
	}
	// 未设置上下文时不发送 quality，保持旧插件契约不变
	if _, err := f.ResolveURL(context.Background(), "lxmusic", `{}`, song, true); err != nil {
		t.Fatalf("ResolveURL without quality: %v", err)
	}
	req = nil
	_ = json.Unmarshal(inv.body, &req)
	if _, exists := req["quality"]; exists {
		t.Fatalf("unexpected quality without context: %v", req["quality"])
	}
}
