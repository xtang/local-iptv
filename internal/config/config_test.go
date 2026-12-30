package config

import (
	"path/filepath"
	"testing"
)

func TestLoadExampleConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "configs", "config.example.json"))
	if err != nil {
		t.Fatalf("Load example config failed: %v", err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Errorf("unexpected ListenAddr: %q", cfg.ListenAddr)
	}
	if len(cfg.Sources.M3U) == 0 {
		t.Errorf("expected default M3U sources")
	}
	if len(cfg.Sources.FavoriteChannels) == 0 {
		t.Errorf("expected curated favorite channels")
	}
}
