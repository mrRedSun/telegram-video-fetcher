package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	bolt "go.etcd.io/bbolt"
)

func TestCaptionFromMetadataPerSite(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
	}{
		{"instagram post ignores generic title", `{"extractor_key":"Instagram","id":"A","title":"Video by someone","description":"  Sunset #beach\r\nline two "}`, "Sunset #beach\nline two"},
		{"instagram without caption", `{"extractor_key":"Instagram","id":"A","title":"Post by someone","description":""}`, ""},
		{"tiktok description", `{"extractor_key":"TikTok","id":"7","title":"dance","description":"dance #fyp"}`, "dance #fyp"},
		{"tiktok placeholder title", `{"extractor_key":"TikTok","id":"7","title":"TikTok video #7","description":""}`, ""},
		{"youtube short title and description", `{"extractor_key":"Youtube","id":"x","title":"My short","description":"#shorts funny"}`, "My short\n\n#shorts funny"},
		{"youtube title only", `{"extractor_key":"Youtube","id":"x","title":"My short","description":""}`, "My short"},
		{"reddit title fallback", `{"extractor_key":"Reddit","id":"r","title":"Look at this","description":null}`, "Look at this"},
		{"carousel uses playlist caption", `{"_type":"playlist","extractor_key":"Instagram","title":"Post by a","description":"album text","entries":[{"description":"entry text"}]}`, "album text"},
		{"carousel falls back to first entry", `{"_type":"playlist","extractor_key":"Instagram","title":"Post by a","entries":[{"extractor_key":"Instagram","description":"entry text"},{"description":"other"}]}`, "entry text"},
		{"invalid JSON", `not json`, ""},
	} {
		if got := captionFromMetadata([]byte(tc.raw)); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestTruncateCaptionCountsUTF16(t *testing.T) {
	short := strings.Repeat("a", maxCaptionUnits)
	if truncateCaption(short) != short {
		t.Fatal("caption at the limit was shortened")
	}
	// Each emoji is two UTF-16 units; the cut must not split one.
	long := strings.Repeat("😀", maxCaptionUnits)
	got := truncateCaption(long)
	units := len(utf16.Encode([]rune(got)))
	if units > maxCaptionUnits || !strings.HasSuffix(got, "…") || strings.ContainsRune(got, '�') {
		t.Fatalf("got %d units, suffix ok=%v", units, strings.HasSuffix(got, "…"))
	}
}

func TestCaptionedCacheRoundTrip(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "cache.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := &cache{db: db}
	if err := c.init(); err != nil {
		t.Fatal(err)
	}
	items := []cachedMedia{{kindVideo, "v"}}
	if err := c.putMedia("k", items, "hello {world}"); err != nil {
		t.Fatal(err)
	}
	got, caption, err := c.getMedia("k")
	if err != nil || len(got) != 1 || got[0] != items[0] || caption != "hello {world}" {
		t.Fatalf("got %#v %q %v", got, caption, err)
	}
	// Uncaptioned video-only entries keep the bare file_id encoding.
	if err := c.putMedia("plain", items, ""); err != nil {
		t.Fatal(err)
	}
	if raw, _ := c.get("plain"); raw != "v" {
		t.Fatalf("plain encoding = %q", raw)
	}
	if err := c.put("bad", `{"caption":"x","items":[]}`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.getMedia("bad"); err == nil {
		t.Fatal("empty captioned entry accepted")
	}
}

func TestUploadsAndCachedSendsCarryCaption(t *testing.T) {
	type request struct {
		path    string
		caption string
		media   []map[string]any
	}
	requests := make(chan request, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got request
		got.path = r.URL.Path
		if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				t.Error(err)
			}
			got.caption = r.FormValue("caption")
			_ = json.Unmarshal([]byte(r.FormValue("media")), &got.media)
		} else {
			var payload struct {
				Caption string           `json:"caption"`
				Media   []map[string]any `json:"media"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			got.caption, got.media = payload.Caption, payload.Media
		}
		requests <- got
		switch r.URL.Path {
		case "/sendMediaGroup":
			_, _ = w.Write([]byte(`{"ok":true,"result":[{"photo":[{"file_id":"p"}]},{"video":{"file_id":"v"}}]}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true,"result":{"video":{"file_id":"v"}}}`))
		}
	}))
	defer server.Close()
	a := &api{base: server.URL, client: server.Client()}
	dir := t.TempDir()
	path := filepath.Join(dir, "x")
	if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	j := job{ChatID: 1, MessageID: 2}

	if _, err := a.upload(t.Context(), j, []preparedMedia{{Kind: kindVideo, Path: path, Meta: videoMeta{1, 1, 1}}}, "cap"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got.path != "/sendVideo" || got.caption != "cap" {
		t.Fatalf("single upload: %#v", got)
	}
	album := []preparedMedia{{Kind: kindPhoto, Path: path}, {Kind: kindVideo, Path: path, Meta: videoMeta{1, 1, 1}}}
	if _, err := a.upload(t.Context(), j, album, "cap"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; len(got.media) != 2 || got.media[0]["caption"] != "cap" || got.media[1]["caption"] != nil {
		t.Fatalf("album upload: %#v", got)
	}
	if err := a.sendCached(t.Context(), j, []cachedMedia{{kindVideo, "v"}}, "cap"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got.path != "/sendVideo" || got.caption != "cap" {
		t.Fatalf("cached single: %#v", got)
	}
	if err := a.sendCached(t.Context(), j, []cachedMedia{{kindPhoto, "p"}, {kindVideo, "v"}}, "cap"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; len(got.media) != 2 || got.media[0]["caption"] != "cap" || got.media[1]["caption"] != nil {
		t.Fatalf("cached album: %#v", got)
	}
	if err := a.sendCached(t.Context(), j, []cachedMedia{{kindVideo, "v"}}, ""); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got.caption != "" {
		t.Fatalf("empty caption sent: %#v", got)
	}
}
