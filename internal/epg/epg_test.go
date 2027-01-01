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

func TestParseJSONEPGAndMatchAliases(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	t1 := time.Date(2027, 1, 1, 18, 29, 0, 0, loc)
	t2 := time.Date(2027, 1, 1, 19, 30, 0, 0, loc)
	t3 := time.Date(2027, 1, 1, 20, 35, 0, 0, loc)

	jsonPayload := `{
		"cctv5plus": {
			"channelName": "CCTV-5+ 体育赛事",
			"program": [
				{"t": "实况录像-WTT总决赛2026 比赛 5", "st": ` + formatInt64(t1.Unix()) + `, "et": ` + formatInt64(t2.Unix()) + `},
				{"t": "2026浙江省城市篮球联赛", "st": ` + formatInt64(t2.Unix()) + `, "et": ` + formatInt64(t3.Unix()) + `}
			]
		},
		"cctvfyzq": {
			"channelName": "CCTV-风云足球",
			"program": [
				{"t": "实况录像-女足世界杯", "st": ` + formatInt64(t1.Unix()) + `, "et": ` + formatInt64(t3.Unix()) + `}
			]
		},
		"btvty": {
			"channelName": "北京体育休闲",
			"program": [
				{"t": "晚间体育新闻", "st": ` + formatInt64(t1.Unix()) + `, "et": ` + formatInt64(t3.Unix()) + `}
			]
		}
	}`

	now := time.Date(2027, 1, 1, 18, 45, 0, 0, loc)
	parsed, err := ParseFeed(bytes.NewBufferString(jsonPayload), now.Add(-6*time.Hour), now.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("ParseFeed JSON failed: %v", err)
	}

	st := NewStore(config.EPGConfig{
		URLs:              []string{"memory"},
		HighlightLabel:    "乒乓球",
		HighlightKeywords: []string{"WTT", "乒乓"},
	}, "TestUA")
	st.byNormKey = parsed

	snap := st.Query(now, []channels.Channel{
		{ID: "cctv5p", Name: "CCTV-5+ 赛事"},
		{ID: "fyzq", Name: "风云足球", Match: []string{"风云足球", "CCTV-风云足球"}},
		{ID: "brtvty", Name: "BRTV 体育休闲", Match: []string{"BRTV体育休闲", "北京体育休闲"}},
	})

	if g := snap.ByChannel["cctv5p"]; g.Current == nil || !g.Current.Highlight || g.Current.CleanTitle != "WTT总决赛2026 比赛 5" {
		t.Fatalf("unexpected cctv5p guide: %+v", g)
	}
	if g := snap.ByChannel["fyzq"]; g.Current == nil || g.Current.CleanTitle != "女足世界杯" {
		t.Fatalf("unexpected fyzq guide: %+v", g)
	}
	if g := snap.ByChannel["brtvty"]; g.Current == nil || g.Current.CleanTitle != "晚间体育新闻" {
		t.Fatalf("unexpected brtvty alias guide: %+v", g)
	}
	if len(snap.Highlights) != 1 || !snap.Highlights[0].Live || snap.Highlights[0].ChannelID != "cctv5p" {
		t.Fatalf("expected live WTT highlight on cctv5p, got %+v", snap.Highlights)
	}
}

func formatInt64(v int64) string {
	return time.Unix(v, 0).Format("") + func(n int64) string {
		if n == 0 {
			return "0"
		}
		var b [24]byte
		i := len(b)
		for n > 0 {
			i--
			b[i] = byte('0' + n%10)
			n /= 10
		}
		return string(b[i:])
	}(v)
}
