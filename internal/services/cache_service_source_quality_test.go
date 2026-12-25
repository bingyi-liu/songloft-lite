package services

import (
	"context"
	"os"
	"testing"

	"songloft/internal/models"
)

func TestNormalizeSourceQuality(t *testing.T) {
	cases := map[string]string{
		"320k": "320k", "FLAC": "flac", " flac24bit ": "flac24bit",
		"128k": "128k", "": "", "mp3": "", "999k": "", "flac;rm": "",
	}
	for input, want := range cases {
		if got := NormalizeSourceQuality(input); got != want {
			t.Errorf("NormalizeSourceQuality(%q)=%q, want %q", input, got, want)
		}
	}
}

func TestSourceQualityVariantCacheIsIsolated(t *testing.T) {
	c, _ := newValidationCache(t)
	ctx := context.Background()
	song := &models.Song{
		ID: 8801, Type: models.TypeRemote, Duration: 40,
		PluginEntryPath: "lxmusic", DedupKey: "quality-song", SourceData: `{}`,
	}
	makeTemp := func() string {
		path := validationTempFile(t, validationWAV(40, 8000))
		return path
	}
	flacPath, err := c.FinalizeSourceVariant(ctx, song, "flac", makeTemp(), ".wav")
	if err != nil {
		t.Fatalf("FinalizeSourceVariant(flac): %v", err)
	}
	mp3Path, err := c.FinalizeSourceVariant(ctx, song, "320k", makeTemp(), ".wav")
	if err != nil {
		t.Fatalf("FinalizeSourceVariant(320k): %v", err)
	}
	if flacPath == mp3Path {
		t.Fatalf("source-quality variants collided: %s", flacPath)
	}
	if _, err := os.Stat(flacPath); err != nil {
		t.Fatalf("flac variant missing: %v", err)
	}
	if _, err := os.Stat(mp3Path); err != nil {
		t.Fatalf("320k variant missing: %v", err)
	}
	if got, ok := c.FindCachedSourceVariant(ctx, song, "flac"); !ok || got != flacPath {
		t.Fatalf("FindCachedSourceVariant(flac)=%q,%v want %q", got, ok, flacPath)
	}
	if got, ok := c.FindCachedSourceVariant(ctx, song, "320k"); !ok || got != mp3Path {
		t.Fatalf("FindCachedSourceVariant(320k)=%q,%v want %q", got, ok, mp3Path)
	}
	if _, ok := c.FindCachedSourceVariant(ctx, song, "128k"); ok {
		t.Fatal("unexpected 128k variant hit")
	}
	if _, ok := c.FindCachedFileBySong(song); ok {
		t.Fatal("source-quality variant must not become the default base cache")
	}
}
