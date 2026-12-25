package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"songloft/internal/fileutil"
	"songloft/internal/models"
	"songloft/internal/services/source"
)

// NormalizeSourceQuality 校验音源侧质量参数（与 lxmusic 插件 body.quality 对齐）。
// 非法值返回空串，调用方按原逻辑处理。
func NormalizeSourceQuality(raw string) string {
	q := strings.ToLower(strings.TrimSpace(raw))
	switch q {
	case "128k", "320k", "flac", "flac24bit":
		return q
	default:
		return ""
	}
}

const sourceQualityCacheMarker = ".sq"

func sourceQualityVariantKey(song *models.Song, quality string) string {
	key := cacheKeyOf(song)
	if key == "" {
		key = "src"
	}
	return key + sourceQualityCacheMarker + sanitizeCacheKey(quality)
}

func (c *CacheService) sourceQualityVariantDirBase(songID int64, key string) (string, string) {
	return c.getCachePath(songID, key)
}

// FindCachedSourceVariant 查找某个音源质量对应的原格式缓存（不转码）。
func (c *CacheService) FindCachedSourceVariant(ctx context.Context, song *models.Song, quality string) (string, bool) {
	q := NormalizeSourceQuality(quality)
	if q == "" || song == nil || song.BypassCache {
		return "", false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dir, base := c.sourceQualityVariantDirBase(song.ID, sourceQualityVariantKey(song, q))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, base+".") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		path := filepath.Join(dir, name)
		if err := c.validateAudioFile(ctx, song, path, true); err != nil {
			_ = c.removeCachedFile(path)
			continue
		}
		c.touchLRUCache(path)
		return path, true
	}
	return "", false
}

// FinalizeSourceVariant 把流式代理下载完成的原格式文件落到 quality 专属缓存路径。
// 不更新 songs.cache_path（主缓存槽位仍保持默认播放链路），也不做 ffmpeg 转码。
func (c *CacheService) FinalizeSourceVariant(ctx context.Context, song *models.Song, quality, tmpPath, ext string) (string, error) {
	q := NormalizeSourceQuality(quality)
	if q == "" || song == nil {
		return "", errors.New("invalid source quality")
	}
	if song.BypassCache {
		return "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validateAudioFile(ctx, song, tmpPath, false); err != nil {
		c.reportInvalidAudio(song, err)
		return "", err
	}
	ext = strings.ToLower(strings.TrimSpace(ext))
	if ext == "" {
		ext = ".mp3"
	}
	if !strings.HasPrefix(ext, ".") {
		ext = "." + ext
	}
	dir, base := c.sourceQualityVariantDirBase(song.ID, sourceQualityVariantKey(song, q))
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("mkdir source variant cache dir: %w", err)
	}
	finalPath := filepath.Join(dir, base+ext)
	if _, err := os.Stat(finalPath); err == nil {
		_ = os.Remove(finalPath)
	}
	if err := fileutil.MoveFile(tmpPath, finalPath); err != nil {
		return "", fmt.Errorf("move source variant cache: %w", err)
	}
	c.touchLRUCache(finalPath)
	return finalPath, nil
}

// ResolveURLWithSourceQuality 按指定音源质量向插件解析播放链接（不下载）。
func (c *CacheService) ResolveURLWithSourceQuality(ctx context.Context, song *models.Song, quality string) (*source.ResolvedURL, error) {
	q := NormalizeSourceQuality(quality)
	if q == "" {
		return nil, errors.New("invalid source quality")
	}
	if c.orchestrator == nil {
		return nil, ErrNoOrchestrator
	}
	return c.orchestrator.ResolveURL(source.WithSourceQuality(ctx, q), songInfoOf(song))
}

// GetSourceVariant 同步解析并按指定音源质量下载一份原格式缓存（用于 prefetch 预热）。
func (c *CacheService) GetSourceVariant(ctx context.Context, song *models.Song, quality string) (string, error) {
	q := NormalizeSourceQuality(quality)
	if q == "" || song == nil {
		return "", errors.New("invalid source quality")
	}
	if path, ok := c.FindCachedSourceVariant(ctx, song, q); ok {
		return path, nil
	}
	resolved, err := c.ResolveURLWithSourceQuality(ctx, song, q)
	if err != nil {
		return "", err
	}
	tmpPath, ext, err := c.downloadExternalToTemp(ctx, resolved.URL, resolved.Headers)
	if err != nil {
		return "", err
	}
	finalPath, err := c.FinalizeSourceVariant(ctx, song, q, tmpPath, ext)
	if err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	go c.EvictLRU()
	return finalPath, nil
}

// AsyncDownloadSourceVariant 客户端提前断开时，后台补齐指定音源质量的原格式缓存。
func (c *CacheService) AsyncDownloadSourceVariant(ctx context.Context, song *models.Song, quality, url string, headers map[string]string) {
	q := NormalizeSourceQuality(quality)
	if q == "" || song == nil || song.BypassCache {
		return
	}
	if _, ok := c.FindCachedSourceVariant(ctx, song, q); ok {
		return
	}
	tmpPath, ext, err := c.downloadExternalToTemp(ctx, url, headers)
	if err != nil {
		slog.Warn("async source variant cache download failed", "songId", song.ID, "sourceQuality", q, "error", err)
		return
	}
	finalPath, err := c.FinalizeSourceVariant(ctx, song, q, tmpPath, ext)
	if err != nil {
		_ = os.Remove(tmpPath)
		slog.Warn("async source variant cache finalize failed", "songId", song.ID, "sourceQuality", q, "error", err)
		return
	}
	slog.Info("source variant cached", "songId", song.ID, "sourceQuality", q, "path", finalPath)
	go c.EvictLRU()
}
