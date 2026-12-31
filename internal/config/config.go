package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type Config struct {
	ListenAddr    string        `json:"listen_addr"`
	AdvertiseHost string        `json:"advertise_host"`
	HistoryPath   string        `json:"history_path"`
	DLNA          DLNAConfig    `json:"dlna"`
	Stream        StreamConfig  `json:"stream"`
	Sources       SourcesConfig `json:"sources"`
	EPG           EPGConfig     `json:"epg"`
}

type EPGConfig struct {
	URLs               []string `json:"urls"`
	RefreshIntervalMin int      `json:"refresh_interval_min"`
	HighlightLabel     string   `json:"highlight_label,omitempty"`
	HighlightKeywords  []string `json:"highlight_keywords,omitempty"`
}

type DLNAConfig struct {
	DeviceNameContains string `json:"device_name_contains"`
	LocationURL        string `json:"location_url"`
	Interface          string `json:"interface"`
	SSDPTimeoutSec     int    `json:"ssdp_timeout_sec"`
	PlayDelayMs        int    `json:"play_delay_ms"`
}

type StreamConfig struct {
	FFmpegPath      string `json:"ffmpeg_path"`
	UserAgent       string `json:"user_agent"`
	IdleGraceSec    int    `json:"idle_grace_sec"`
	StartTimeoutSec int    `json:"start_timeout_sec"`
	RingBufferKB    int    `json:"ring_buffer_kb"`
	TranscodeAudio  bool   `json:"transcode_audio"`
	VAAPIDevice     string `json:"vaapi_device,omitempty"`
	VideoBitrate    string `json:"video_bitrate,omitempty"`
	VideoMaxRate    string `json:"video_maxrate,omitempty"`
	IPv4Only        bool   `json:"ipv4_only"`
}

type SourcesConfig struct {
	M3U                      []string          `json:"m3u"`
	RefreshIntervalMin       int               `json:"refresh_interval_min"`
	FavoriteChannels         []FavoriteChannel `json:"favorite_channels"`
	ShowAllIfNoFavorites     bool              `json:"show_all_if_no_favorites"`
	MaxChannels              int               `json:"max_channels"`
	PreferManualOnly         bool              `json:"prefer_manual_only,omitempty"`
	ExcludeURLPatterns       []string          `json:"exclude_url_patterns,omitempty"`
	DeprioritizeHostPrefixes []string          `json:"deprioritize_host_prefixes,omitempty"`
}

type FavoriteChannel struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	Section        string         `json:"section,omitempty"`
	Match          []string       `json:"match"`
	ManualURLs     []StreamSource `json:"manual_urls,omitempty"`
	ManualOnly     *bool          `json:"manual_only,omitempty"`
	InputFormat    string         `json:"input_format,omitempty"`
	TranscodeAudio *bool          `json:"transcode_audio,omitempty"`
	TranscodeVideo *bool          `json:"transcode_video,omitempty"`
}

type StreamSource struct {
	URL            string            `json:"url"`
	UserAgent      string            `json:"user_agent,omitempty"`
	Referer        string            `json:"referer,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	InputFormat    string            `json:"input_format,omitempty"`
	TranscodeAudio *bool             `json:"transcode_audio,omitempty"`
	TranscodeVideo *bool             `json:"transcode_video,omitempty"`
}

func Default() *Config {
	return &Config{
		ListenAddr:  ":8080",
		HistoryPath: "/data/watch_history.jsonl",
		DLNA: DLNAConfig{
			SSDPTimeoutSec: 3,
			PlayDelayMs:    250,
		},
		Stream: StreamConfig{
			FFmpegPath:      "ffmpeg",
			UserAgent:       "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
			IdleGraceSec:    25,
			StartTimeoutSec: 8,
			RingBufferKB:    2048,
			TranscodeAudio:  false,
			VideoBitrate:    "6M",
			VideoMaxRate:    "8M",
			IPv4Only:        true,
		},
		Sources: SourcesConfig{
			RefreshIntervalMin:   360,
			ShowAllIfNoFavorites: true,
			MaxChannels:          30,
		},
		EPG: EPGConfig{
			RefreshIntervalMin: 360,
			HighlightLabel:     "重点节目",
		},
	}
}

func Load(path string) (*Config, error) {
	cfg := Default()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config %q: %w", path, err)
		}
		cleaned := stripJSONComments(raw)
		if err := json.Unmarshal(cleaned, cfg); err != nil {
			return nil, fmt.Errorf("parse config %q: %w", path, err)
		}
	}

	applyEnvOverrides(cfg)
	applyDefaults(cfg)
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("IPTV_LISTEN_ADDR")); v != "" {
		cfg.ListenAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_ADVERTISE_HOST")); v != "" {
		cfg.AdvertiseHost = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_HISTORY_PATH")); v != "" {
		cfg.HistoryPath = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_DLNA_INTERFACE")); v != "" {
		cfg.DLNA.Interface = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_DLNA_DEVICE")); v != "" {
		cfg.DLNA.DeviceNameContains = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_DLNA_LOCATION")); v != "" {
		cfg.DLNA.LocationURL = v
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_FFMPEG_PATH")); v != "" {
		cfg.Stream.FFmpegPath = v
	}
	if v := strings.ToLower(strings.TrimSpace(os.Getenv("IPTV_TRANSCODE_AUDIO"))); v == "true" || v == "1" {
		cfg.Stream.TranscodeAudio = true
	} else if v == "false" || v == "0" {
		cfg.Stream.TranscodeAudio = false
	}
	if v := strings.TrimSpace(os.Getenv("IPTV_VAAPI_DEVICE")); v != "" {
		cfg.Stream.VAAPIDevice = v
	}
}

func applyDefaults(cfg *Config) {
	def := Default()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = def.ListenAddr
	}
	if cfg.DLNA.SSDPTimeoutSec <= 0 {
		cfg.DLNA.SSDPTimeoutSec = def.DLNA.SSDPTimeoutSec
	}
	if cfg.DLNA.PlayDelayMs < 0 {
		cfg.DLNA.PlayDelayMs = def.DLNA.PlayDelayMs
	}
	if cfg.Stream.FFmpegPath == "" {
		cfg.Stream.FFmpegPath = def.Stream.FFmpegPath
	}
	if cfg.Stream.UserAgent == "" {
		cfg.Stream.UserAgent = def.Stream.UserAgent
	}
	if cfg.Stream.IdleGraceSec <= 0 {
		cfg.Stream.IdleGraceSec = def.Stream.IdleGraceSec
	}
	if cfg.Stream.StartTimeoutSec <= 0 {
		cfg.Stream.StartTimeoutSec = def.Stream.StartTimeoutSec
	}
	if cfg.Stream.RingBufferKB <= 0 {
		cfg.Stream.RingBufferKB = def.Stream.RingBufferKB
	}
	if strings.TrimSpace(cfg.Stream.VideoBitrate) == "" {
		cfg.Stream.VideoBitrate = def.Stream.VideoBitrate
	}
	if strings.TrimSpace(cfg.Stream.VideoMaxRate) == "" {
		cfg.Stream.VideoMaxRate = def.Stream.VideoMaxRate
	}
	if cfg.Sources.RefreshIntervalMin <= 0 {
		cfg.Sources.RefreshIntervalMin = def.Sources.RefreshIntervalMin
	}
	if cfg.Sources.MaxChannels <= 0 {
		cfg.Sources.MaxChannels = def.Sources.MaxChannels
	}
	if cfg.EPG.RefreshIntervalMin <= 0 {
		cfg.EPG.RefreshIntervalMin = def.EPG.RefreshIntervalMin
	}
	if cfg.EPG.HighlightLabel == "" {
		cfg.EPG.HighlightLabel = def.EPG.HighlightLabel
	}
}

// stripJSONComments removes // line comments outside of JSON strings.
func stripJSONComments(in []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(in))
	inString := false
	escaped := false

	for i := 0; i < len(in); i++ {
		c := in[i]
		if inString {
			out.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			out.WriteByte(c)
			continue
		}
		if c == '/' && i+1 < len(in) && in[i+1] == '/' {
			for i < len(in) && in[i] != '\n' {
				i++
			}
			if i < len(in) {
				out.WriteByte('\n')
			}
			continue
		}
		out.WriteByte(c)
	}
	return out.Bytes()
}
