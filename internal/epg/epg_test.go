package epg

import (
	"bytes"
	"compress/gzip"
	"testing"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
)

func TestParseXMLTVGzipAndQueryHighlights(t *testing.T) {
	xmlData := `<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="1">
    <display-name>CCTV5</display-name>
  </channel>
  <channel id="2">
    <display-name>CCTV16</display-name>
  </channel>
  <programme start="20261230100000 +0800" stop="20261230113000 +0800" channel="2">
    <title>实况录像（奥林匹克）-WTT总决赛2026 比赛 1</title>
  </programme>
  <programme start="20261230100000 +0800" stop="20261230110000 +0800" channel="1">
    <title>体育新闻</title>
  </programme>
  <programme start="20261230142800 +0800" stop="20261230160000 +0800" channel="1">
    <title>实况录像-WTT总决赛2026 比赛 3</title>
  </programme>
</tv>`

	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, _ = zw.Write([]byte(xmlData))
	_ = zw.Close()

	loc := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 30, 10, 30, 0, 0, loc)

	parsed, err := ParseXMLTV(&gzBuf, now.Add(-6*time.Hour), now.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("ParseXMLTV failed: %v", err)
	}

	st := NewStore(config.EPGConfig{
		URLs:              []string{"memory"},
		HighlightLabel:    "乒乓球",
		HighlightKeywords: []string{"乒乓", "WTT"},
	}, "TestUA")
	st.byNormKey = parsed

	chans := []channels.Channel{
		{ID: "cctv5", Name: "CCTV-5 体育"},
		{ID: "cctv16", Name: "CCTV-16 奥运"},
	}

	snap := st.Query(now, chans)
	if !snap.Enabled {
		t.Fatal("expected EPG enabled")
	}

	g5 := snap.ByChannel["cctv5"]
	if g5.Current == nil || g5.Current.CleanTitle != "体育新闻" {
		t.Fatalf("unexpected cctv5 current: %+v", g5.Current)
	}
	if g5.Next == nil || !g5.Next.Highlight || g5.Next.CleanTitle != "WTT总决赛2026 比赛 3" {
		t.Fatalf("unexpected cctv5 next: %+v", g5.Next)
	}

	g16 := snap.ByChannel["cctv16"]
	if g16.Current == nil || !g16.Current.Highlight || g16.Current.CleanTitle != "WTT总决赛2026 比赛 1" {
		t.Fatalf("unexpected cctv16 current: %+v", g16.Current)
	}

	if len(snap.Highlights) != 2 {
		t.Fatalf("expected 2 highlight items, got %d: %+v", len(snap.Highlights), snap.Highlights)
	}
	if !snap.Highlights[0].Live || snap.Highlights[0].ChannelID != "cctv16" {
		t.Fatalf("expected live cctv16 highlight first, got: %+v", snap.Highlights[0])
	}
	if snap.Highlights[1].Live || snap.Highlights[1].ChannelID != "cctv5" {
		t.Fatalf("expected upcoming cctv5 highlight second, got: %+v", snap.Highlights[1])
	}
}

func TestParseXMLTVDeduplicatesChannelKeys(t *testing.T) {
	xmlData := `<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="10"><display-name>CCTV5+</display-name></channel>
  <channel id="11"><display-name>CCTV5+ HD</display-name></channel>
  <programme start="20261230100000 +0800" stop="20261230110000 +0800" channel="10">
    <title>首播 2026乒乓球超级联赛</title>
  </programme>
  <programme start="20261230110000 +0800" stop="20261230120000 +0800" channel="10">
    <title>赛场直击-网球公开赛</title>
  </programme>
  <programme start="20261230100000 +0800" stop="20261230110000 +0800" channel="11">
    <title>重复频道节目</title>
  </programme>
</tv>`

	loc := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 30, 10, 30, 0, 0, loc)
	parsed, err := ParseXMLTV(bytes.NewBufferString(xmlData), now.Add(-6*time.Hour), now.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("ParseXMLTV failed: %v", err)
	}
	if len(parsed["cctv5+"]) != 2 {
		t.Fatalf("expected 2 non-duplicated programmes for cctv5+, got %d", len(parsed["cctv5+"]))
	}

	st := NewStore(config.EPGConfig{URLs: []string{"memory"}}, "TestUA")
	st.byNormKey = parsed
	snap := st.Query(now, []channels.Channel{{ID: "cctv5p", Name: "CCTV-5+ 体育赛事"}})
	g := snap.ByChannel["cctv5+"]
	_ = g
	gp := snap.ByChannel["cctv5p"]
	if gp.Current == nil || gp.Current.CleanTitle != "2026乒乓球超级联赛" {
		t.Fatalf("unexpected current: %+v", gp.Current)
	}
	if gp.Next == nil || gp.Next.CleanTitle != "网球公开赛" || !gp.Next.Start.After(now) {
		t.Fatalf("unexpected next: %+v", gp.Next)
	}
}
