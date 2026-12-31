package channels

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"local-iptv/internal/config"
)

func TestNormalizeName(t *testing.T) {
	cases := map[string]string{
		"CCTV-1 综合 HD": "cctv1",
		"CCTV01高清":     "cctv1",
		"CCTV-4 中文国际":  "cctv4",
		"CCTV-4K 超高清":  "cctv4k",
		"CCTV4K":       "cctv4k",
		"CCTV-5+ 体育赛事": "cctv5+",
		"CCTV5+HD":     "cctv5+",
		"湖南卫视 [1080P]": "湖南卫视",
		"湖南卫视 蓝光":      "湖南卫视",
	}
	for in, want := range cases {
		if got := NormalizeName(in); got != want {
			t.Errorf("NormalizeName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseM3UAndIPv4Filter(t *testing.T) {
	sample := `#EXTM3U
#EXTINF:-1 tvg-id="CCTV1" tvg-name="CCTV1" group-title="央视",CCTV-1 综合 HD
#EXTVLCOPT:http-user-agent=CustomUA/1.0
#EXTVLCOPT:http-referrer=https://ref.example.com
http://1.2.3.4:8080/cctv1.m3u8
#EXTINF:-1 tvg-name="CCTV1",CCTV-1 IPv6
http://[2409:8087::1]/cctv1.m3u8
#EXTINF:-1 tvg-name="湖南卫视",湖南卫视
http://5.6.7.8/hunan.m3u8|User-Agent=KodiUA&Referer=https://hunan.example.com
`
	entries, err := ParseM3U(strings.NewReader(sample), true)
	if err != nil {
		t.Fatalf("ParseM3U failed: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2 (IPv6 should be skipped)", len(entries))
	}
	if entries[0].Source.UserAgent != "CustomUA/1.0" || entries[0].Source.Referer != "https://ref.example.com" {
		t.Errorf("unexpected VLC headers: %+v", entries[0].Source)
	}
	if entries[1].Source.URL != "http://5.6.7.8/hunan.m3u8" || entries[1].Source.UserAgent != "KodiUA" || entries[1].Source.Referer != "https://hunan.example.com" {
		t.Errorf("unexpected Kodi pipe headers: %+v", entries[1].Source)
	}
}

func TestStoreAggregationAndCooldown(t *testing.T) {
	dir := t.TempDir()
	m3uPath := filepath.Join(dir, "test.m3u")
	content := `#EXTM3U
#EXTINF:-1,CCTV-1 综合
http://10.0.0.1/a.m3u8
#EXTINF:-1,CCTV01 HD
http://10.0.0.2/b.m3u8
#EXTINF:-1,CCTV1
http://10.0.0.1/a.m3u8
`
	if err := os.WriteFile(m3uPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	store := NewStore(config.SourcesConfig{
		M3U: []string{m3uPath},
		FavoriteChannels: []config.FavoriteChannel{
			{ID: "cctv1", Name: "CCTV-1 综合", Match: []string{"CCTV-1"}},
		},
	}, true, "TestUA")

	if err := store.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	ch, ok := store.Get("cctv1")
	if !ok {
		t.Fatal("expected cctv1 channel")
	}
	if len(ch.Sources) != 2 {
		t.Fatalf("expected 2 deduplicated sources, got %d", len(ch.Sources))
	}

	// Marking first URL failed should move it to the back on subsequent Get().
	store.MarkSourceFailed("http://10.0.0.1/a.m3u8", time.Minute)
	ch2, _ := store.Get("cctv1")
	if ch2.Sources[0].URL != "http://10.0.0.2/b.m3u8" {
		t.Fatalf("expected healthy source first, got %s", ch2.Sources[0].URL)
	}
}

func TestExcludeURLPatternsDirectAndRedirect(t *testing.T) {
	dir := t.TempDir()
	m3uPath := filepath.Join(dir, "filter.m3u")
	content := `#EXTM3U
#EXTINF:-1,CCTV-5
http://bad.example.com/live/ch.m3u8?auth=trial
#EXTINF:-1,CCTV-5
http://good.example.com/live/ch.m3u8
`
	if err := os.WriteFile(m3uPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	store := NewStore(config.SourcesConfig{
		M3U:                []string{m3uPath},
		ExcludeURLPatterns: []string{"auth=trial"},
		FavoriteChannels: []config.FavoriteChannel{
			{ID: "cctv5", Name: "CCTV-5", Match: []string{"CCTV-5"}},
		},
	}, true, "TestUA")

	if err := store.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	ch, ok := store.Get("cctv5")
	if !ok || len(ch.Sources) != 1 || ch.Sources[0].URL != "http://good.example.com/live/ch.m3u8" {
		t.Fatalf("expected trial ad URL filtered out, got %+v", ch.Sources)
	}

	if !matchesAnyPattern("http://198.51.100.10:88/applive/102.m3u8", []string{"/applive/"}) {
		t.Fatal("expected /applive/ pattern to match")
	}
}

func TestPreferManualOnlyAndPerChannelOverride(t *testing.T) {
	dir := t.TempDir()
	m3uPath := filepath.Join(dir, "manual.m3u")
	content := `#EXTM3U
#EXTINF:-1 tvg-logo="http://example.com/c5.png",CCTV-5
http://public.example.com/cctv5.m3u8
#EXTINF:-1 tvg-logo="http://example.com/c5p.png",CCTV-5+
http://public.example.com/cctv5p.m3u8
#EXTINF:-1 tvg-logo="http://example.com/local.png",LocalTV
http://public.example.com/local.m3u8
`
	if err := os.WriteFile(m3uPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	allowPublic := false
	store := NewStore(config.SourcesConfig{
		M3U:              []string{m3uPath},
		PreferManualOnly: true,
		FavoriteChannels: []config.FavoriteChannel{
			{
				ID:         "cctv5",
				Name:       "CCTV-5",
				Match:      []string{"CCTV-5"},
				ManualURLs: []config.StreamSource{{URL: "http://192.0.2.10:4022/rtp/239.0.0.1:8000"}},
			},
			{
				ID:         "cctv5p",
				Name:       "CCTV-5+",
				Match:      []string{"CCTV-5+"},
				ManualURLs: []config.StreamSource{{URL: "http://192.0.2.10:4022/rtp/239.0.0.2:8000"}},
				ManualOnly: &allowPublic,
			},
			{
				ID:    "local",
				Name:  "LocalTV",
				Match: []string{"LocalTV"},
			},
		},
	}, true, "TestUA")

	if err := store.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}

	c5, ok := store.Get("cctv5")
	if !ok || len(c5.Sources) != 1 || c5.Sources[0].URL != "http://192.0.2.10:4022/rtp/239.0.0.1:8000" {
		t.Fatalf("expected cctv5 to keep manual URL only, got %+v", c5.Sources)
	}
	if c5.Logo != "http://example.com/c5.png" {
		t.Fatalf("expected logo preserved from M3U metadata, got %q", c5.Logo)
	}

	c5p, ok := store.Get("cctv5p")
	if !ok || len(c5p.Sources) != 2 {
		t.Fatalf("expected manual_only=false override to include public fallback, got %+v", c5p.Sources)
	}

	loc, ok := store.Get("local")
	if !ok || len(loc.Sources) != 1 || loc.Sources[0].URL != "http://public.example.com/local.m3u8" {
		t.Fatalf("expected channel without manual URLs to still use M3U sources, got %+v", loc.Sources)
	}
}
