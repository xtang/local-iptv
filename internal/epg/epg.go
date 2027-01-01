package epg

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
)

type Program struct {
	Title      string    `json:"title"`
	CleanTitle string    `json:"clean_title"`
	Start      time.Time `json:"start"`
	Stop       time.Time `json:"stop"`
	Highlight  bool      `json:"highlight,omitempty"`
}

type ChannelGuide struct {
	Current *Program `json:"current,omitempty"`
	Next    *Program `json:"next,omitempty"`
}

type HighlightItem struct {
	ChannelID   string    `json:"channel_id"`
	ChannelName string    `json:"channel_name"`
	Title       string    `json:"title"`
	CleanTitle  string    `json:"clean_title"`
	Start       time.Time `json:"start"`
	Stop        time.Time `json:"stop"`
	Live        bool      `json:"live"`
}

type Snapshot struct {
	Enabled        bool                    `json:"enabled"`
	HighlightLabel string                  `json:"highlight_label,omitempty"`
	UpdatedAt      time.Time               `json:"updated_at,omitempty"`
	ByChannel      map[string]ChannelGuide `json:"by_channel"`
	Highlights     []HighlightItem         `json:"highlights"`
}

type rawProgram struct {
	Title string
	Start time.Time
	Stop  time.Time
}

type Store struct {
	cfg    config.EPGConfig
	ua     string
	client *http.Client

	mu          sync.RWMutex
	byNormKey   map[string][]rawProgram
	lastRefresh time.Time
}

var titlePrefixPatterns = []*regexp.Regexp{
	regexp.MustCompile(`^实况录像[（(][^）)]*[）)]\s*[-—:：]?\s*`),
	regexp.MustCompile(`^实况录像\s*[-—:：]\s*`),
	regexp.MustCompile(`^赛场直击\s*[-—:：]\s*`),
	regexp.MustCompile(`^奥林匹克典藏\s*[-—:：]\s*`),
	regexp.MustCompile(`^国际足球赛场\s*[-—:：]\s*`),
	regexp.MustCompile(`^顶级赛事\s*[-—:：]\s*`),
	regexp.MustCompile(`^赛事集锦\s*[-—:：]\s*`),
	regexp.MustCompile(`^(?:首播|重播|直播)\s+`),
}

func NewStore(cfg config.EPGConfig, userAgent string) *Store {
	return &Store{
		cfg:       cfg,
		ua:        userAgent,
		client:    &http.Client{Timeout: 25 * time.Second},
		byNormKey: make(map[string][]rawProgram),
	}
}

func (s *Store) UpdateConfig(cfg config.EPGConfig, userAgent string) {
	s.mu.Lock()
	s.cfg = cfg
	s.ua = userAgent
	if len(cfg.URLs) == 0 {
		s.byNormKey = make(map[string][]rawProgram)
		s.lastRefresh = time.Time{}
	}
	s.mu.Unlock()
}

func (s *Store) Enabled() bool {
	s.mu.RLock()
	enabled := len(s.cfg.URLs) > 0
	s.mu.RUnlock()
	return enabled
}

func (s *Store) Refresh(ctx context.Context) error {
	s.mu.RLock()
	urls := append([]string(nil), s.cfg.URLs...)
	ua := s.ua
	s.mu.RUnlock()
	if len(urls) == 0 {
		return nil
	}

	merged := make(map[string][]rawProgram)
	var errs []string

	now := time.Now()
	windowStart := now.Add(-6 * time.Hour)
	windowEnd := now.Add(36 * time.Hour)

	for _, u := range urls {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		data, err := s.fetchAndParse(ctx, u, ua, windowStart, windowEnd)
		if err != nil {
			slog.Warn("failed to load epg feed", "url", u, "err", err)
			errs = append(errs, fmt.Sprintf("%s: %v", u, err))
			continue
		}
		addedCh := 0
		for k, progs := range data {
			if _, exists := merged[k]; !exists && len(progs) > 0 {
				sort.Slice(progs, func(i, j int) bool {
					return progs[i].Start.Before(progs[j].Start)
				})
				merged[k] = progs
				addedCh++
			}
		}
		slog.Info("loaded epg feed", "url", u, "channels_added", addedCh)
	}

	if len(merged) == 0 && len(errs) > 0 {
		return fmt.Errorf("all epg feeds failed: %s", strings.Join(errs, "; "))
	}

	s.mu.Lock()
	s.byNormKey = merged
	s.lastRefresh = time.Now()
	s.mu.Unlock()
	slog.Info("epg schedule ready", "indexed_keys", len(merged))
	return nil
}

func (s *Store) StartAutoRefresh(ctx context.Context) {
	s.mu.RLock()
	interval := time.Duration(s.cfg.RefreshIntervalMin) * time.Minute
	s.mu.RUnlock()
	if interval <= 0 {
		interval = 6 * time.Hour
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !s.Enabled() {
					continue
				}
				if err := s.Refresh(ctx); err != nil {
					slog.Warn("periodic epg refresh failed", "err", err)
				}
			}
		}
	}()
}

// Query resolves current/next programmes and highlighted matches for the given channels at now.
func (s *Store) Query(now time.Time, chans []channels.Channel) Snapshot {
	s.mu.RLock()
	cfg := s.cfg
	updatedAt := s.lastRefresh
	index := s.byNormKey
	s.mu.RUnlock()

	enabled := len(cfg.URLs) > 0
	snap := Snapshot{
		Enabled:        enabled,
		HighlightLabel: cfg.HighlightLabel,
		UpdatedAt:      updatedAt,
		ByChannel:      make(map[string]ChannelGuide),
		Highlights:     make([]HighlightItem, 0),
	}
	if !enabled || len(index) == 0 {
		return snap
	}

	todayEnd := time.Date(now.Year(), now.Month(), now.Day(), 23, 59, 59, 0, now.Location())
	seenHighlight := make(map[string]struct{})

	for _, ch := range chans {
		progs := lookupChannelProgs(index, ch)
		if len(progs) == 0 {
			continue
		}

		var guide ChannelGuide
		for i := range progs {
			p := progs[i]
			if !p.Start.After(now) && p.Stop.After(now) {
				prog := toProgram(p, cfg.HighlightKeywords)
				guide.Current = &prog
				for j := i + 1; j < len(progs); j++ {
					if progs[j].Start.After(now) {
						next := toProgram(progs[j], cfg.HighlightKeywords)
						guide.Next = &next
						break
					}
				}
				break
			}
			if p.Start.After(now) {
				next := toProgram(progs[i], cfg.HighlightKeywords)
				guide.Next = &next
				break
			}
		}
		if guide.Current != nil || guide.Next != nil {
			snap.ByChannel[ch.ID] = guide
		}

		// Collect live or remaining-today highlights for this channel.
		if len(cfg.HighlightKeywords) > 0 {
			for _, p := range progs {
				if !p.Stop.After(now) || p.Start.After(todayEnd) {
					continue
				}
				if !matchesHighlight(p.Title, cfg.HighlightKeywords) {
					continue
				}
				clean := CleanTitle(p.Title)
				dedupKey := p.Start.Format("15:04") + "|" + strings.ToLower(clean)
				if _, dup := seenHighlight[dedupKey]; dup {
					continue
				}
				seenHighlight[dedupKey] = struct{}{}
				snap.Highlights = append(snap.Highlights, HighlightItem{
					ChannelID:   ch.ID,
					ChannelName: ch.Name,
					Title:       p.Title,
					CleanTitle:  clean,
					Start:       p.Start,
					Stop:        p.Stop,
					Live:        !p.Start.After(now) && p.Stop.After(now),
				})
			}
		}
	}

	sort.Slice(snap.Highlights, func(i, j int) bool {
		if snap.Highlights[i].Live != snap.Highlights[j].Live {
			return snap.Highlights[i].Live
		}
		return snap.Highlights[i].Start.Before(snap.Highlights[j].Start)
	})
	return snap
}

func toProgram(p rawProgram, keywords []string) Program {
	return Program{
		Title:      p.Title,
		CleanTitle: CleanTitle(p.Title),
		Start:      p.Start,
		Stop:       p.Stop,
		Highlight:  matchesHighlight(p.Title, keywords),
	}
}

func matchesHighlight(title string, keywords []string) bool {
	if len(keywords) == 0 || title == "" {
		return false
	}
	lower := strings.ToLower(title)
	for _, kw := range keywords {
		kw = strings.ToLower(strings.TrimSpace(kw))
		if kw != "" && strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func lookupChannelProgs(index map[string][]rawProgram, ch channels.Channel) []rawProgram {
	candidates := []string{
		channels.NormalizeName(ch.Name),
		channels.NormalizeName(ch.ID),
	}
	for _, alias := range ch.Match {
		if k := channels.NormalizeName(alias); k != "" {
			candidates = append(candidates, k)
		}
	}
	// Handle common CHC naming variant between M3U and EPG ("CHC家庭影院" <-> "CHC家庭电影").
	if strings.Contains(ch.Name, "家庭影院") {
		candidates = append(candidates, channels.NormalizeName(strings.ReplaceAll(ch.Name, "家庭影院", "家庭电影")))
	}
	for _, k := range candidates {
		if k == "" {
			continue
		}
		if progs, ok := index[k]; ok && len(progs) > 0 {
			return progs
		}
	}
	return nil
}

func (s *Store) fetchAndParse(ctx context.Context, src, ua string, winStart, winEnd time.Time) (map[string][]rawProgram, error) {
	if strings.Contains(src, "{date}") {
		now := time.Now()
		dates := []string{now.Format("20060102")}
		if now.Hour() >= 22 {
			dates = append(dates, now.Add(24*time.Hour).Format("20060102"))
		}
		merged := make(map[string][]rawProgram)
		var lastErr error
		for _, d := range dates {
			expanded := strings.ReplaceAll(src, "{date}", d)
			part, err := s.fetchSingleFeed(ctx, expanded, ua, winStart, winEnd)
			if err != nil {
				lastErr = err
				continue
			}
			for k, progs := range part {
				merged[k] = append(merged[k], progs...)
			}
		}
		if len(merged) == 0 && lastErr != nil {
			return nil, lastErr
		}
		return merged, nil
	}
	return s.fetchSingleFeed(ctx, src, ua, winStart, winEnd)
}

func (s *Store) fetchSingleFeed(ctx context.Context, src, ua string, winStart, winEnd time.Time) (map[string][]rawProgram, error) {
	var rc io.ReadCloser
	if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
		if err != nil {
			return nil, err
		}
		if ua != "" {
			req.Header.Set("User-Agent", ua)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			resp.Body.Close()
			return nil, fmt.Errorf("http %d", resp.StatusCode)
		}
		rc = resp.Body
	} else {
		f, err := os.Open(src)
		if err != nil {
			return nil, err
		}
		rc = f
	}
	defer rc.Close()

	return ParseFeed(rc, winStart, winEnd)
}

// ParseFeed auto-detects JSON EPG payloads (such as CNTV's epginfo3 format) vs XMLTV (plain or gzipped).
func ParseFeed(r io.Reader, winStart, winEnd time.Time) (map[string][]rawProgram, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	magic, err := br.Peek(2)
	if err != nil && err != io.EOF {
		return nil, err
	}

	var reader io.Reader = br
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, fmt.Errorf("gzip reader: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	decReader := bufio.NewReaderSize(reader, 64*1024)
	peek, _ := decReader.Peek(64)
	trimmed := strings.TrimSpace(string(peek))
	if strings.HasPrefix(trimmed, "{") {
		return ParseJSONEPG(decReader, winStart, winEnd)
	}
	return ParseXMLTV(decReader, winStart, winEnd)
}

// ParseJSONEPG parses real-time JSON EPG feeds structured as:
// { "<channel_key>": { "channelName": "...", "program": [ { "t": "Title", "st": 1700000000, "et": 1700003600 } ] } }.
func ParseJSONEPG(r io.Reader, winStart, winEnd time.Time) (map[string][]rawProgram, error) {
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r).Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode json epg: %w", err)
	}

	type jsonProg struct {
		Title string `json:"t"`
		Start int64  `json:"st"`
		Stop  int64  `json:"et"`
	}
	type jsonChannel struct {
		ChannelName string     `json:"channelName"`
		Program     []jsonProg `json:"program"`
	}

	out := make(map[string][]rawProgram)
	for key, val := range raw {
		var ch jsonChannel
		if err := json.Unmarshal(val, &ch); err != nil || len(ch.Program) == 0 {
			continue
		}

		progs := make([]rawProgram, 0, len(ch.Program))
		for _, p := range ch.Program {
			title := strings.TrimSpace(p.Title)
			if title == "" || p.Start <= 0 || p.Stop <= p.Start {
				continue
			}
			st := time.Unix(p.Start, 0)
			et := time.Unix(p.Stop, 0)
			if !winStart.IsZero() && et.Before(winStart) {
				continue
			}
			if !winEnd.IsZero() && st.After(winEnd) {
				continue
			}
			progs = append(progs, rawProgram{
				Title: title,
				Start: st,
				Stop:  et,
			})
		}
		if len(progs) == 0 {
			continue
		}
		sort.Slice(progs, func(i, j int) bool {
			return progs[i].Start.Before(progs[j].Start)
		})

		keys := make([]string, 0, 3)
		if k := channels.NormalizeName(ch.ChannelName); k != "" {
			keys = append(keys, k)
		}
		if trimmed := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(ch.ChannelName), "CCTV-"), "CCTV"); trimmed != "" && trimmed != ch.ChannelName {
			if k := channels.NormalizeName(trimmed); k != "" {
				keys = append(keys, k)
			}
		}
		if k := channels.NormalizeName(key); k != "" {
			keys = append(keys, k)
		}
		for _, k := range keys {
			if _, exists := out[k]; !exists {
				out[k] = progs
			}
		}
	}
	return out, nil
}

// ParseXMLTV streams an XMLTV feed (plain XML or gzip-compressed) and indexes programmes by normalized channel name.
func ParseXMLTV(r io.Reader, winStart, winEnd time.Time) (map[string][]rawProgram, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	magic, err := br.Peek(2)
	if err != nil && err != io.EOF {
		return nil, err
	}

	var xmlReader io.Reader = br
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, fmt.Errorf("gzip reader: %w", err)
		}
		defer gz.Close()
		xmlReader = gz
	}

	dec := xml.NewDecoder(xmlReader)
	type xmlChanMeta struct {
		id        string
		primary   []string
		secondary []string
	}
	var chanOrder []string
	chanMeta := make(map[string]*xmlChanMeta)
	byID := make(map[string][]rawProgram)

	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode xmltv: %w", err)
		}

		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}

		switch se.Name.Local {
		case "channel":
			var c struct {
				ID           string   `xml:"id,attr"`
				DisplayNames []string `xml:"display-name"`
			}
			if err := dec.DecodeElement(&c, &se); err != nil {
				continue
			}
			if c.ID == "" {
				continue
			}
			primary, secondary := extractChannelKeys(c.ID, c.DisplayNames)
			if len(primary) == 0 && len(secondary) == 0 {
				continue
			}
			if _, exists := chanMeta[c.ID]; !exists {
				chanOrder = append(chanOrder, c.ID)
				chanMeta[c.ID] = &xmlChanMeta{id: c.ID}
			}
			chanMeta[c.ID].primary = append(chanMeta[c.ID].primary, primary...)
			chanMeta[c.ID].secondary = append(chanMeta[c.ID].secondary, secondary...)

		case "programme":
			var p struct {
				Start   string `xml:"start,attr"`
				Stop    string `xml:"stop,attr"`
				Channel string `xml:"channel,attr"`
				Title   string `xml:"title"`
			}
			if err := dec.DecodeElement(&p, &se); err != nil {
				continue
			}
			title := strings.TrimSpace(p.Title)
			if title == "" || p.Channel == "" {
				continue
			}
			start, ok1 := parseXMLTVTime(p.Start)
			stop, ok2 := parseXMLTVTime(p.Stop)
			if !ok1 || !ok2 || !stop.After(start) {
				continue
			}
			if !winStart.IsZero() && stop.Before(winStart) {
				continue
			}
			if !winEnd.IsZero() && start.After(winEnd) {
				continue
			}

			if _, exists := chanMeta[p.Channel]; !exists {
				chanOrder = append(chanOrder, p.Channel)
				k := channels.NormalizeName(p.Channel)
				var prim []string
				if k != "" {
					prim = []string{k}
				}
				chanMeta[p.Channel] = &xmlChanMeta{id: p.Channel, primary: prim}
			}
			byID[p.Channel] = append(byID[p.Channel], rawProgram{Title: title, Start: start, Stop: stop})
		}
	}

	// Keep one clean timeline per normalized channel key so duplicate XMLTV channel IDs
	// never interleave or duplicate programmes.
	out := make(map[string][]rawProgram)
	for _, id := range chanOrder {
		progs := byID[id]
		if len(progs) == 0 {
			continue
		}
		for _, k := range chanMeta[id].primary {
			if _, exists := out[k]; !exists {
				out[k] = progs
			}
		}
	}
	for _, id := range chanOrder {
		progs := byID[id]
		if len(progs) == 0 {
			continue
		}
		for _, k := range chanMeta[id].secondary {
			if _, exists := out[k]; !exists {
				out[k] = progs
			}
		}
	}
	return out, nil
}

func extractChannelKeys(id string, names []string) (primary []string, secondary []string) {
	seenPrim := make(map[string]struct{})
	seenSec := make(map[string]struct{})
	addPrim := func(s string) {
		k := channels.NormalizeName(s)
		if k == "" {
			return
		}
		if _, ok := seenPrim[k]; !ok {
			seenPrim[k] = struct{}{}
			primary = append(primary, k)
		}
	}
	addSec := func(s string) {
		k := channels.NormalizeName(s)
		if k == "" {
			return
		}
		if _, ok := seenPrim[k]; ok {
			return
		}
		if _, ok := seenSec[k]; !ok {
			seenSec[k] = struct{}{}
			secondary = append(secondary, k)
		}
	}
	addPrim(id)
	for _, n := range names {
		addPrim(n)
		// Some Chinese EPGs pack aliases separated by "-" (e.g. "CCTV5+-体育赛事").
		if strings.Contains(n, "-") && !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(n)), "CCTV-") {
			for _, part := range strings.Split(n, "-") {
				part = strings.TrimSpace(part)
				if len([]rune(part)) >= 3 {
					addSec(part)
				}
			}
		}
	}
	return primary, secondary
}

func parseXMLTVTime(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	layouts := []string{
		"20060102150405 -0700",
		"20060102150405-0700",
		"200601021504 -0700",
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	// Fallback without timezone offset: interpret in local time.
	if len(s) >= 14 {
		if t, err := time.ParseInLocation("20060102150405", s[:14], time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// CleanTitle trims verbose broadcast prefixes so titles stay short and legible on mobile buttons.
func CleanTitle(title string) string {
	s := strings.TrimSpace(title)
	for _, re := range titlePrefixPatterns {
		s = re.ReplaceAllString(s, "")
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return strings.TrimSpace(title)
	}
	return s
}
