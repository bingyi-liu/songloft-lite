package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
)

// DiscoverPluginInvoker is the subset of jsplugin.Manager.InvokeHTTP that the
// discover aggregator needs (same shape as services/source.PluginInvoker).
type DiscoverPluginInvoker interface {
	InvokeHTTP(
		ctx context.Context,
		entryPath, method, path string,
		query interface{},
		body []byte,
	) (statusCode int, respHeaders map[string]string, respBody []byte, err error)
}

const discoverPluginEntry = "lxmusic"

// Canonical discovery models. Both clients (player-lynx and the miot plugin
// web UI) consume these shapes verbatim; raw lxmusic alias handling lives only
// here.
type DiscoverSong struct {
	Key         string         `json:"key"`
	Title       string         `json:"title"`
	Artist      string         `json:"artist"`
	Album       string         `json:"album"`
	DurationSec float64        `json:"durationSec"`
	Cover       string         `json:"cover"`
	Source      string         `json:"source"`
	SourceData  map[string]any `json:"sourceData"`
	Raw         map[string]any `json:"raw"`
}

type DiscoverPlaylist struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	Cover     string  `json:"cover"`
	Author    string  `json:"author"`
	PlayCount float64 `json:"playCount"`
	Total     float64 `json:"total"`
	Source    string  `json:"source"`
}

type DiscoverBoard struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Cover  string `json:"cover"`
	Source string `json:"source"`
}

type DiscoverSongPage struct {
	Items   []DiscoverSong `json:"items"`
	Total   float64        `json:"total"`
	HasMore bool           `json:"hasMore"`
}

type DiscoverPlaylistPage struct {
	Items   []DiscoverPlaylist `json:"items"`
	Total   float64            `json:"total"`
	HasMore bool               `json:"hasMore"`
}

type DiscoverPlaylistDetail struct {
	Info    DiscoverPlaylist `json:"info"`
	Songs   []DiscoverSong   `json:"songs"`
	Total   float64          `json:"total"`
	HasMore bool             `json:"hasMore"`
}

type DiscoverTag struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type DiscoverTags struct {
	Hot  []DiscoverTag `json:"hot"`
	Tags []DiscoverTag `json:"tags"`
}

type DiscoverHotTerm struct {
	Keyword string `json:"keyword"`
	Tag     string `json:"tag"`
}

const discoverCacheTTL = 3 * time.Minute
const discoverCacheMaxEntries = 256

type discoverCacheEntry struct {
	value     any
	expiresAt time.Time
}

type discoverInflightCall struct {
	done  chan struct{}
	value any
	err   error
}

type DiscoverHandler struct {
	invoker  DiscoverPluginInvoker
	mu       sync.Mutex
	cache    map[string]discoverCacheEntry
	inflight map[string]*discoverInflightCall
}

func NewDiscoverHandler(invoker DiscoverPluginInvoker) *DiscoverHandler {
	return &DiscoverHandler{
		invoker:  invoker,
		cache:    make(map[string]discoverCacheEntry),
		inflight: make(map[string]*discoverInflightCall),
	}
}

func (h *DiscoverHandler) RegisterRoutes(r chi.Router) {
	r.Get("/discover/hotsearch", h.HotSearch)
	r.Post("/discover/search", h.Search)
	r.Get("/discover/songlist/tags", h.SonglistTags)
	r.Get("/discover/songlist/sorts", h.SonglistSorts)
	r.Get("/discover/songlist/list", h.Songlists)
	r.Get("/discover/songlist/search", h.SearchSonglists)
	r.Get("/discover/songlist/detail", h.SonglistDetail)
	r.Get("/discover/leaderboard/boards", h.LeaderboardBoards)
	r.Get("/discover/leaderboard/list", h.LeaderboardSongs)
}

func discoverError(w http.ResponseWriter, err error) {
	status := http.StatusBadGateway
	if errors.Is(err, errDiscoverBadRequest) {
		status = http.StatusBadRequest
	}
	respondError(w, status, "发现服务暂时不可用", nil)
}

var errDiscoverBadRequest = errors.New("invalid discover request")

func (h *DiscoverHandler) call(ctx context.Context, method, path string, query url.Values, body any) (any, error) {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	key := method + "\x00" + path + "\x00" + query.Encode() + "\x00" + string(payload)
	now := time.Now()
	h.mu.Lock()
	if entry, ok := h.cache[key]; ok {
		if now.Before(entry.expiresAt) {
			value := entry.value
			h.mu.Unlock()
			return value, nil
		}
		delete(h.cache, key)
	}
	if inflight, ok := h.inflight[key]; ok {
		h.mu.Unlock()
		select {
		case <-inflight.done:
			return inflight.value, inflight.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &discoverInflightCall{done: make(chan struct{})}
	h.inflight[key] = call
	h.mu.Unlock()

	value, err := h.invoke(ctx, method, path, query, payload)

	h.mu.Lock()
	if err == nil {
		if len(h.cache) >= discoverCacheMaxEntries {
			for k, entry := range h.cache {
				if time.Now().After(entry.expiresAt) {
					delete(h.cache, k)
				}
			}
			if len(h.cache) >= discoverCacheMaxEntries {
				h.cache = make(map[string]discoverCacheEntry)
			}
		}
		h.cache[key] = discoverCacheEntry{value: value, expiresAt: time.Now().Add(discoverCacheTTL)}
	}
	call.value = value
	call.err = err
	delete(h.inflight, key)
	close(call.done)
	h.mu.Unlock()
	return value, err
}

func (h *DiscoverHandler) invoke(ctx context.Context, method, path string, query url.Values, payload []byte) (any, error) {
	if h.invoker == nil {
		return nil, errors.New("plugin invoker unavailable")
	}
	var q interface{}
	if len(query) > 0 {
		q = query
	}
	status, _, raw, err := h.invoker.InvokeHTTP(ctx, discoverPluginEntry, method, "/api"+path, q, payload)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("lxmusic HTTP %d", status)
	}
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return nil, err
	}
	if env, ok := decoded.(map[string]any); ok {
		if codeRaw, has := env["code"]; has {
			code, _ := strconv.ParseFloat(fmt.Sprint(codeRaw), 64)
			if code != 0 && code != 200 {
				msg := strings.TrimSpace(discoverStr(env["msg"]))
				if msg == "" {
					msg = fmt.Sprintf("lxmusic request failed (%v)", codeRaw)
				}
				return nil, errors.New(msg)
			}
			return env["data"], nil
		}
	}
	return decoded, nil
}

func discoverMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func discoverSlice(v any) []any {
	if s, ok := v.([]any); ok {
		return s
	}
	return nil
}

func discoverStr(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		if math.Trunc(t) == t {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	case int:
		return strconv.Itoa(t)
	case int64:
		return strconv.FormatInt(t, 10)
	default:
		return ""
	}
}

func discoverNum(v any) float64 {
	switch t := v.(type) {
	case json.Number:
		n, _ := t.Float64()
		return n
	case float64:
		return t
	case int:
		return float64(t)
	case int64:
		return float64(t)
	case string:
		n, _ := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return n
	default:
		return 0
	}
}

// discoverCount parses counts that some platforms return as formatted Chinese
// strings such as "90.7万" or "1.2亿", while still accepting plain numbers.
func discoverCount(v any) float64 {
	if s, ok := v.(string); ok {
		s = strings.TrimSpace(s)
		if s == "" {
			return 0
		}
		if n, err := strconv.ParseFloat(s, 64); err == nil {
			return n
		}
		multiplier := 1.0
		if strings.Contains(s, "亿") {
			multiplier = 1e8
		} else if strings.Contains(s, "万") {
			multiplier = 1e4
		}
		end := 0
		dot := false
		for i := 0; i < len(s); i++ {
			ch := s[i]
			if ch >= '0' && ch <= '9' {
				end = i + 1
			} else if ch == '.' && !dot {
				dot = true
				end = i + 1
			} else {
				break
			}
		}
		if end == 0 {
			return 0
		}
		n, err := strconv.ParseFloat(s[:end], 64)
		if err != nil {
			return 0
		}
		return math.Round(n * multiplier)
	}
	return discoverNum(v)
}

func discoverFirstValue(m map[string]any, keys ...string) any {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
			continue
		}
		return v
	}
	return nil
}

func discoverFirstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s := strings.TrimSpace(discoverStr(m[k])); s != "" {
			return s
		}
	}
	return ""
}

func discoverFirstNum(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		if n := discoverNum(m[k]); n != 0 {
			return n
		}
	}
	return 0
}

func parseDiscoverClock(text string) float64 {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0
	}
	parts := strings.Split(text, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0
	}
	total := 0.0
	for _, p := range parts {
		n, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return 0
		}
		total = total*60 + n
	}
	return total
}

func discoverDurationSec(m map[string]any) float64 {
	if n := discoverNum(m["duration"]); n > 0 {
		if n > 10000 {
			return math.Round(n / 1000)
		}
		return math.Round(n)
	}
	if s := discoverStr(m["interval"]); s != "" {
		return parseDiscoverClock(s)
	}
	if s, ok := m["duration"].(string); ok {
		return parseDiscoverClock(s)
	}
	return 0
}

func normalizeDiscoverSong(raw any, fallbackSource string) *DiscoverSong {
	m := discoverMap(raw)
	if m == nil {
		return nil
	}
	title := discoverFirstStr(m, "name", "title", "songName")
	if title == "" {
		return nil
	}
	sourceData := map[string]any{}
	if sd := discoverMap(m["source_data"]); sd != nil {
		for k, v := range sd {
			sourceData[k] = v
		}
	} else if s, ok := m["source_data"].(string); ok && strings.TrimSpace(s) != "" {
		_ = json.Unmarshal([]byte(s), &sourceData)
	}
	source := discoverFirstStr(m, "source", "platform")
	if source == "" {
		source = discoverFirstStr(sourceData, "platform")
	}
	if source == "" {
		source = fallbackSource
	}
	if discoverFirstStr(sourceData, "platform") == "" && source != "" {
		sourceData["platform"] = source
	}
	if discoverFirstStr(sourceData, "quality") == "" {
		quality := discoverFirstStr(m, "quality")
		if quality == "" {
			quality = "320k"
		}
		sourceData["quality"] = quality
	}
	if discoverMap(sourceData["songInfo"]) == nil {
		sourceData["songInfo"] = m
	}
	key := discoverFirstStr(m, "id", "songmid", "musicId", "hash", "copyrightId")
	if key == "" {
		key = source + ":" + title + ":" + discoverFirstStr(m, "singer", "artist")
	}
	cover := discoverFirstStr(m, "cover_url", "pic", "img", "cover", "albumPic")
	artist := discoverFirstStr(m, "singer", "artist")
	if artist == "" {
		if arr := discoverSlice(m["singer"]); len(arr) > 0 {
			parts := make([]string, 0, len(arr))
			for _, item := range arr {
				if s := discoverStr(item); s != "" {
					parts = append(parts, s)
				} else if sm := discoverMap(item); sm != nil {
					if s := discoverFirstStr(sm, "name"); s != "" {
						parts = append(parts, s)
					}
				}
			}
			artist = strings.Join(parts, "/")
		}
	}
	return &DiscoverSong{
		Key:         key,
		Title:       title,
		Artist:      artist,
		Album:       discoverFirstStr(m, "album", "albumName"),
		DurationSec: discoverDurationSec(m),
		Cover:       cover,
		Source:      source,
		SourceData:  sourceData,
		Raw:         m,
	}
}

func normalizeDiscoverSongs(list []any, source string) []DiscoverSong {
	out := make([]DiscoverSong, 0, len(list))
	for _, item := range list {
		if s := normalizeDiscoverSong(item, source); s != nil {
			out = append(out, *s)
		}
	}
	return out
}

func normalizeDiscoverPlaylist(raw any, fallbackSource string) *DiscoverPlaylist {
	m := discoverMap(raw)
	if m == nil {
		return nil
	}
	name := discoverFirstStr(m, "name", "title", "specialname")
	id := discoverFirstStr(m, "id", "listId", "content_id", "dissid")
	if name == "" || id == "" {
		return nil
	}
	source := discoverFirstStr(m, "source")
	if source == "" {
		source = fallbackSource
	}
	return &DiscoverPlaylist{
		ID:        id,
		Name:      name,
		Cover:     discoverFirstStr(m, "img", "pic", "cover", "cover_url", "imgurl"),
		Author:    discoverFirstStr(m, "author", "creator", "nickname", "singer"),
		PlayCount: discoverCount(discoverFirstValue(m, "play_count", "playCount", "playnum", "hits", "listen_num")),
		Total:     discoverFirstNum(m, "total", "song_count", "songCount"),
		Source:    source,
	}
}

func normalizeDiscoverBoard(raw any, fallbackSource string) *DiscoverBoard {
	m := discoverMap(raw)
	if m == nil {
		return nil
	}
	id := discoverFirstStr(m, "id", "bangid", "board_id", "boardId")
	name := discoverFirstStr(m, "name", "title")
	if id == "" || name == "" {
		return nil
	}
	source := discoverFirstStr(m, "source")
	if source == "" {
		source = fallbackSource
	}
	return &DiscoverBoard{
		ID:     id,
		Name:   name,
		Cover:  discoverFirstStr(m, "img", "pic", "cover", "cover_url"),
		Source: source,
	}
}

func discoverPageList(data any) ([]any, map[string]any) {
	if list := discoverSlice(data); list != nil {
		return list, nil
	}
	m := discoverMap(data)
	if m == nil {
		return nil, nil
	}
	return discoverSlice(m["list"]), m
}

func discoverSongPage(data any, source string) DiscoverSongPage {
	rawList, meta := discoverPageList(data)
	songs := normalizeDiscoverSongs(rawList, source)
	total := discoverFirstNum(meta, "total")
	if total == 0 {
		total = float64(len(songs))
	}
	hasMore := false
	if meta != nil {
		if b, ok := meta["has_more"].(bool); ok {
			hasMore = b
		} else {
			limit := discoverFirstNum(meta, "limit") // page_size handled below
			if limit == 0 {
				limit = discoverFirstNum(meta, "page_size")
			}
			hasMore = limit > 0 && total > limit
		}
	}
	return DiscoverSongPage{Items: songs, Total: total, HasMore: hasMore}
}

func discoverPlaylistPage(data any, source string) DiscoverPlaylistPage {
	rawList, meta := discoverPageList(data)
	items := make([]DiscoverPlaylist, 0, len(rawList))
	for _, raw := range rawList {
		if p := normalizeDiscoverPlaylist(raw, source); p != nil {
			items = append(items, *p)
		}
	}
	total := discoverFirstNum(meta, "total")
	if total == 0 {
		total = float64(len(items))
	}
	hasMore := false
	if meta != nil {
		if b, ok := meta["has_more"].(bool); ok {
			hasMore = b
		} else {
			limit := discoverFirstNum(meta, "limit")
			if limit == 0 {
				limit = discoverFirstNum(meta, "page_size")
			}
			hasMore = limit > 0 && total > limit
		}
	}
	return DiscoverPlaylistPage{Items: items, Total: total, HasMore: hasMore}
}

func normalizeDiscoverTags(raw any) []DiscoverTag {
	list := discoverSlice(raw)
	out := make([]DiscoverTag, 0, len(list))
	for _, item := range list {
		if m := discoverMap(item); m != nil {
			id := discoverFirstStr(m, "id", "tag_id", "tagId", "name")
			name := discoverFirstStr(m, "name", "title")
			if name == "" {
				name = id
			}
			if id != "" && name != "" {
				out = append(out, DiscoverTag{ID: id, Name: name})
			}
			continue
		}
		name := strings.TrimSpace(discoverStr(item))
		if name != "" {
			out = append(out, DiscoverTag{ID: name, Name: name})
		}
	}
	return out
}

func discoverQuery(r *http.Request) url.Values {
	return r.URL.Query()
}

// @Summary 热门搜索
// @Tags 发现
// @Produce json
// @Param source query string false "平台 ID"
// @Success 200 {array} DiscoverHotTerm
// @Security BearerAuth
// @Router /discover/hotsearch [get]
func (h *DiscoverHandler) HotSearch(w http.ResponseWriter, r *http.Request) {
	q := url.Values{}
	if source := r.URL.Query().Get("source"); source != "" {
		q.Set("source", source)
	}
	data, err := h.call(r.Context(), http.MethodGet, "/hotsearch", q, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	var rawList []any
	if list := discoverSlice(data); list != nil {
		rawList = list
	} else if m := discoverMap(data); m != nil {
		rawList = discoverSlice(m["list"])
	}
	terms := make([]DiscoverHotTerm, 0, len(rawList))
	for _, item := range rawList {
		if m := discoverMap(item); m != nil {
			keyword := discoverFirstStr(m, "keyword", "name", "title", "word")
			if keyword != "" {
				tag := discoverFirstStr(m, "tag", "type")
				terms = append(terms, DiscoverHotTerm{Keyword: keyword, Tag: tag})
			}
			continue
		}
		if keyword := strings.TrimSpace(discoverStr(item)); keyword != "" {
			terms = append(terms, DiscoverHotTerm{Keyword: keyword})
		}
	}
	respondJSON(w, http.StatusOK, terms)
}

// @Summary 搜索歌曲/歌单
// @Tags 发现
// @Accept json
// @Produce json
// @Success 200 {object} DiscoverSongPage
// @Security BearerAuth
// @Router /discover/search [post]
func (h *DiscoverHandler) Search(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Keyword  string  `json:"keyword"`
		SourceID string  `json:"source_id"`
		Type     string  `json:"type"`
		Page     float64 `json:"page"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&input); err != nil {
		discoverError(w, errDiscoverBadRequest)
		return
	}
	keyword := strings.TrimSpace(input.Keyword)
	if keyword == "" {
		respondJSON(w, http.StatusOK, DiscoverSongPage{Items: []DiscoverSong{}, Total: 0, HasMore: false})
		return
	}
	source := strings.TrimSpace(input.SourceID)
	if source == "" {
		source = "tx"
	}
	kind := strings.TrimSpace(input.Type)
	if kind == "" {
		kind = "song"
	}
	page := input.Page
	if page < 1 {
		page = 1
	}
	body := map[string]any{"keyword": keyword, "source_id": source, "type": kind, "page": page}
	data, err := h.call(r.Context(), http.MethodPost, "/search", nil, body)
	if err != nil {
		discoverError(w, err)
		return
	}
	respondJSON(w, http.StatusOK, discoverSongPage(data, source))
}

// @Summary 歌单标签
// @Tags 发现
// @Produce json
// @Success 200 {object} DiscoverTags
// @Security BearerAuth
// @Router /discover/songlist/tags [get]
func (h *DiscoverHandler) SonglistTags(w http.ResponseWriter, r *http.Request) {
	source := r.URL.Query().Get("source_id")
	q := url.Values{"source_id": []string{source}}
	data, err := h.call(r.Context(), http.MethodGet, "/songlist/tags", q, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	obj := discoverMap(data)
	respondJSON(w, http.StatusOK, DiscoverTags{
		Hot:  normalizeDiscoverTags(obj["hot"]),
		Tags: normalizeDiscoverTags(obj["tags"]),
	})
}

// @Summary 歌单排序
// @Tags 发现
// @Produce json
// @Success 200 {array} DiscoverTag
// @Security BearerAuth
// @Router /discover/songlist/sorts [get]
func (h *DiscoverHandler) SonglistSorts(w http.ResponseWriter, r *http.Request) {
	source := r.URL.Query().Get("source_id")
	data, err := h.call(r.Context(), http.MethodGet, "/songlist/sorts", url.Values{"source_id": []string{source}}, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	respondJSON(w, http.StatusOK, normalizeDiscoverTags(data))
}

// @Summary 歌单列表
// @Tags 发现
// @Produce json
// @Success 200 {object} DiscoverPlaylistPage
// @Security BearerAuth
// @Router /discover/songlist/list [get]
func (h *DiscoverHandler) Songlists(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	source := q.Get("source_id")
	if source == "" {
		source = "tx"
	}
	params := url.Values{"source_id": {source}, "sort_id": {q.Get("sort_id")}, "tag_id": {q.Get("tag_id")}, "page": {q.Get("page")}}
	if params.Get("page") == "" {
		params.Set("page", "1")
	}
	data, err := h.call(r.Context(), http.MethodGet, "/songlist/list", params, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	respondJSON(w, http.StatusOK, discoverPlaylistPage(data, source))
}

// @Summary 搜索歌单
// @Tags 发现
// @Produce json
// @Success 200 {object} DiscoverPlaylistPage
// @Security BearerAuth
// @Router /discover/songlist/search [get]
func (h *DiscoverHandler) SearchSonglists(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	source := q.Get("source_id")
	if source == "" {
		source = "tx"
	}
	params := url.Values{"source_id": {source}, "keyword": {strings.TrimSpace(q.Get("keyword"))}, "page": {q.Get("page")}}
	if params.Get("page") == "" {
		params.Set("page", "1")
	}
	data, err := h.call(r.Context(), http.MethodGet, "/songlist/search", params, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	respondJSON(w, http.StatusOK, discoverPlaylistPage(data, source))
}

// @Summary 歌单详情
// @Tags 发现
// @Produce json
// @Success 200 {object} DiscoverPlaylistDetail
// @Security BearerAuth
// @Router /discover/songlist/detail [get]
func (h *DiscoverHandler) SonglistDetail(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	source := q.Get("source_id")
	if source == "" {
		source = "tx"
	}
	params := url.Values{"source_id": {source}, "id": {q.Get("id")}, "page": {q.Get("page")}}
	if params.Get("page") == "" {
		params.Set("page", "1")
	}
	data, err := h.call(r.Context(), http.MethodGet, "/songlist/detail", params, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	obj := discoverMap(data)
	infoRaw := discoverMap(obj["info"])
	info := DiscoverPlaylist{ID: params.Get("id"), Name: "歌单", Source: source}
	if p := normalizeDiscoverPlaylist(infoRaw, source); p != nil {
		info = *p
	}
	if info.ID == "" {
		info.ID = params.Get("id")
	}
	if info.Name == "" {
		info.Name = "歌单"
	}
	page := discoverSongPage(obj, source)
	respondJSON(w, http.StatusOK, DiscoverPlaylistDetail{Info: info, Songs: page.Items, Total: page.Total, HasMore: page.HasMore})
}

// @Summary 排行榜列表
// @Tags 发现
// @Produce json
// @Success 200 {array} DiscoverBoard
// @Security BearerAuth
// @Router /discover/leaderboard/boards [get]
func (h *DiscoverHandler) LeaderboardBoards(w http.ResponseWriter, r *http.Request) {
	source := r.URL.Query().Get("source_id")
	if source == "" {
		source = "tx"
	}
	data, err := h.call(r.Context(), http.MethodGet, "/leaderboard/boards", url.Values{"source_id": {source}}, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	rawList, _ := discoverPageList(data)
	boards := make([]DiscoverBoard, 0, len(rawList))
	for _, raw := range rawList {
		if b := normalizeDiscoverBoard(raw, source); b != nil {
			boards = append(boards, *b)
		}
	}
	respondJSON(w, http.StatusOK, boards)
}

// @Summary 排行榜歌曲
// @Tags 发现
// @Produce json
// @Success 200 {object} DiscoverSongPage
// @Security BearerAuth
// @Router /discover/leaderboard/list [get]
func (h *DiscoverHandler) LeaderboardSongs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	source := q.Get("source_id")
	if source == "" {
		source = "tx"
	}
	params := url.Values{"source_id": {source}, "board_id": {q.Get("board_id")}, "page": {q.Get("page")}}
	if params.Get("page") == "" {
		params.Set("page", "1")
	}
	data, err := h.call(r.Context(), http.MethodGet, "/leaderboard/list", params, nil)
	if err != nil {
		discoverError(w, err)
		return
	}
	respondJSON(w, http.StatusOK, discoverSongPage(data, source))
}
