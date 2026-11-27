package config

import "testing"

func TestDefaultConfig(t *testing.T) {
	t.Parallel()

	cfg, err := DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig() error = %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() error = %v", err)
	}
	if cfg.ChunkSize%ChunkAlignment != 0 {
		t.Fatalf("default chunk size %d is not aligned to %d", cfg.ChunkSize, ChunkAlignment)
	}
	if cfg.ChunkSize%OneDriveChunkAlignment != 0 {
		t.Fatalf("default chunk size %d is not aligned to OneDrive %d", cfg.ChunkSize, OneDriveChunkAlignment)
	}
	if cfg.LargeLaneWorkers != DefaultLargeLaneWorkers || cfg.SmallLaneWorkers != DefaultSmallLaneWorkers {
		t.Fatalf("unexpected lane worker defaults: large=%d small=%d", cfg.LargeLaneWorkers, cfg.SmallLaneWorkers)
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	valid := func() Config {
		return Config{
			LargeLaneWorkers: 2,
			SmallLaneWorkers: 4,
			ChunkSize:        8 * 1024 * 1024,
			LargeThreshold:   16 * 1024 * 1024,
			TokenFilePath:    "/tmp/tokens.json",
			DBPath:           "/tmp/c2c.db",
			MaxRetries:       5,
		}
	}

	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{name: "valid defaults", mutate: func(c *Config) {}, wantErr: false},
		{name: "valid 256KB chunk", mutate: func(c *Config) { c.ChunkSize = 256 * 1024 }, wantErr: false},
		{name: "unaligned chunk", mutate: func(c *Config) { c.ChunkSize = 1000 * 1024 }, wantErr: true},
		{name: "zero chunk", mutate: func(c *Config) { c.ChunkSize = 0 }, wantErr: true},
		{name: "zero large workers", mutate: func(c *Config) { c.LargeLaneWorkers = 0 }, wantErr: true},
		{name: "zero small workers", mutate: func(c *Config) { c.SmallLaneWorkers = 0 }, wantErr: true},
		{name: "negative threshold", mutate: func(c *Config) { c.LargeThreshold = -1 }, wantErr: true},
		{name: "negative retries", mutate: func(c *Config) { c.MaxRetries = -1 }, wantErr: true},
		{name: "empty token path", mutate: func(c *Config) { c.TokenFilePath = "" }, wantErr: true},
		{name: "empty db path", mutate: func(c *Config) { c.DBPath = "" }, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}
