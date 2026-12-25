package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

type fakeDiscoverInvoker struct {
	calls []struct {
		method, path string
		query        url.Values
		body         string
	}
	respond func(path string) (int, string)
}

func (f *fakeDiscoverInvoker) InvokeHTTP(_ context.Context, entry, method, path string, query interface{}, body []byte) (int, map[string]string, []byte, error) {
	if entry != "lxmusic" {
		return 0, nil, nil, context.Canceled
	}
	var q url.Values
	if v, ok := query.(url.Values); ok {
		q = v
	}
	f.calls = append(f.calls, struct {
		method, path string
		query        url.Values
		body         string
	}{method, path, q, string(body)})
	status, payload := f.respond(path)
	return status, nil, []byte(payload), nil
}

func TestDiscoverCanonicalNormalization(t *testing.T) {
	inv := &fakeDiscoverInvoker{respond: func(path string) (int, string) {
		switch path {
		case "/api/search":
			return 200, `{"code":0,"data":{"list":[
				{"songmid":"m1","name":"晴天","singer":[{"name":"周杰伦"}],"albumName":"叶惠美","interval":"04:29","pic":"https://img/a.jpg","source":"tx"},
				{"id":"2","title":"稻香","artist":"周杰伦","duration":223000,"source_data":"{\"platform\":\"wy\",\"quality\":\"lossless\",\"songInfo\":{\"musicId\":7}}"}
			],"total":2,"limit":2}}`
		case "/api/songlist/list":
			return 200, `{"code":200,"data":{"list":[{"listId":"9","name":"精选","img":"https://img/p.jpg","creator":"u","playCount":1200,"total":30},{"id":"10","name":"热歌","img":"https://img/p2.jpg","author":"v","play_count":"90.7万","total":"50"}],"total":1,"has_more":true}}`
		case "/api/songlist/tags":
			return 200, `{"code":0,"data":{"hot":["热门",{"id":"t","name":"华语"}],"tags":[{"tag_id":"a","title":"流行"}]}}`
		case "/api/leaderboard/boards":
			return 200, `{"code":0,"data":[{"bangid":"b1","name":"热歌榜","pic":"https://img/b.jpg"}]}`
		case "/api/songlist/detail":
			return 200, `{"code":0,"data":{"info":{"dissid":"9","specialname":"精选","imgurl":"https://img/p.jpg"},"list":[{"musicId":"m2","name":"七里香","singer":"周杰伦"}],"total":1}}`
		case "/api/hotsearch":
			return 200, `{"code":0,"data":{"list":["晴天",{"keyword":"稻香","tag":"hot"}]}}`
		default:
			return 500, `{"code":500,"msg":"boom"}`
		}
	}}
	router := chi.NewRouter()
	NewDiscoverHandler(inv).RegisterRoutes(router)

	get := func(target string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	rec := get("/discover/search")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /discover/search = %d", rec.Code)
	}
	req := httptest.NewRequest(http.MethodPost, "/discover/search", strings.NewReader(`{"keyword":"周杰伦","source_id":"tx","page":1}`))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("search = %d %s", rec.Code, rec.Body.String())
	}
	var page DiscoverSongPage
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 2 || len(page.Items) != 2 || page.Items[0].Title != "晴天" || page.Items[0].Artist != "周杰伦" || page.Items[0].DurationSec != 269 {
		t.Fatalf("search page = %+v", page)
	}
	if page.Items[0].SourceData["platform"] != "tx" || page.Items[0].SourceData["quality"] != "320k" || page.Items[0].Key != "m1" {
		t.Fatalf("sourceData missing: %+v", page.Items[0].SourceData)
	}
	second := page.Items[1]
	if second.Source != "wy" || second.DurationSec != 223 || second.SourceData["quality"] != "lossless" || second.SourceData["platform"] != "wy" {
		t.Fatalf("second song = %+v", second)
	}

	rec = get("/discover/songlist/list?source_id=tx&page=2")
	var pl DiscoverPlaylistPage
	if err := json.Unmarshal(rec.Body.Bytes(), &pl); err != nil || rec.Code != 200 {
		t.Fatalf("songlist = %d %s", rec.Code, rec.Body.String())
	}
	if len(pl.Items) != 2 || pl.Items[0].ID != "9" || pl.Items[0].PlayCount != 1200 || !pl.HasMore || pl.Items[0].Source != "tx" {
		t.Fatalf("playlists = %+v", pl)
	}
	if pl.Items[1].PlayCount != 907000 || pl.Items[1].Total != 50 {
		t.Fatalf("formatted play count = %+v", pl.Items[1])
	}

	rec = get("/discover/songlist/tags?source_id=tx")
	var tags DiscoverTags
	if err := json.Unmarshal(rec.Body.Bytes(), &tags); err != nil || len(tags.Hot) != 2 || len(tags.Tags) != 1 || tags.Tags[0].ID != "a" {
		t.Fatalf("tags = %d %s", rec.Code, rec.Body.String())
	}

	rec = get("/discover/leaderboard/boards?source_id=tx")
	var boards []DiscoverBoard
	if err := json.Unmarshal(rec.Body.Bytes(), &boards); err != nil || len(boards) != 1 || boards[0].ID != "b1" {
		t.Fatalf("boards = %d %s", rec.Code, rec.Body.String())
	}

	rec = get("/discover/songlist/detail?source_id=tx&id=9")
	var detail DiscoverPlaylistDetail
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil || detail.Info.ID != "9" || detail.Info.Name != "精选" || len(detail.Songs) != 1 || detail.Total != 1 {
		t.Fatalf("detail = %d %s", rec.Code, rec.Body.String())
	}

	rec = get("/discover/hotsearch?source=tx")
	var terms []DiscoverHotTerm
	if err := json.Unmarshal(rec.Body.Bytes(), &terms); err != nil || len(terms) != 2 || terms[1].Keyword != "稻香" || terms[1].Tag != "hot" {
		t.Fatalf("hotsearch = %d %s", rec.Code, rec.Body.String())
	}

	// Error envelope becomes 502.
	rec = get("/discover/songlist/sorts?source_id=tx")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("error status = %d", rec.Code)
	}
}

func TestDiscoverCachesRepeatedRequests(t *testing.T) {
	inv := &fakeDiscoverInvoker{respond: func(path string) (int, string) {
		if path == "/api/leaderboard/boards" {
			return 200, `{"code":0,"data":[{"bangid":"b1","name":"热歌榜","pic":"https://img/b.jpg"}]}`
		}
		return 500, `{"code":500,"msg":"boom"}`
	}}
	router := chi.NewRouter()
	NewDiscoverHandler(inv).RegisterRoutes(router)
	get := func(target string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	if rec := get("/discover/leaderboard/boards?source_id=tx"); rec.Code != 200 {
		t.Fatalf("first boards = %d", rec.Code)
	}
	if rec := get("/discover/leaderboard/boards?source_id=tx"); rec.Code != 200 {
		t.Fatalf("second boards = %d", rec.Code)
	}
	if len(inv.calls) != 1 {
		t.Fatalf("expected cached response, invoker calls = %d", len(inv.calls))
	}
}
