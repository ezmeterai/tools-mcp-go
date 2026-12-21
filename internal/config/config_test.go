package config

import "testing"

func setRequiredDBEnv(t *testing.T) {
	t.Helper()
	t.Setenv("RECON_DB_DSN", "user:pass@tcp(127.0.0.1:3306)/flip_recon")
	t.Setenv("SYS_DB_DSN", "user:pass@tcp(127.0.0.1:3306)/ezmeterai_production")
}

func TestLoad_FlipDirectDefaults(t *testing.T) {
	setRequiredDBEnv(t)
	t.Setenv("FORWARD_URL", "")
	t.Setenv("FLIP_DIRECT", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected Load() to succeed without FORWARD_URL, got: %v", err)
	}
	if cfg.ForwardURL != "" {
		t.Fatalf("expected empty ForwardURL, got %q", cfg.ForwardURL)
	}
	if !cfg.FlipDirect {
		t.Fatal("expected FlipDirect=true when FORWARD_URL is empty")
	}
}

func TestLoad_ForwardURLDisablesFlipDirectByDefault(t *testing.T) {
	setRequiredDBEnv(t)
	t.Setenv("FORWARD_URL", "https://flip.ezmeterai.id/forward")
	t.Setenv("FLIP_DIRECT", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected Load() to succeed with FORWARD_URL, got: %v", err)
	}
	if cfg.ForwardURL != "https://flip.ezmeterai.id/forward" {
		t.Fatalf("unexpected ForwardURL: %q", cfg.ForwardURL)
	}
	if cfg.FlipDirect {
		t.Fatal("expected FlipDirect=false when FORWARD_URL is set and FLIP_DIRECT is unset")
	}
}

func TestLoad_FlipDirectExplicitOverride(t *testing.T) {
	setRequiredDBEnv(t)
	t.Setenv("FORWARD_URL", "https://flip.ezmeterai.id/forward")
	t.Setenv("FLIP_DIRECT", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected Load() to succeed, got: %v", err)
	}
	if !cfg.FlipDirect {
		t.Fatal("expected FlipDirect=true when explicitly set")
	}
}
