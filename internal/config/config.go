package config

import (
	"fmt"
	"os"
	"path/filepath"
)

const (
	// ChunkAlignment is Google Drive's required 256 KiB alignment for non-final resumable chunks.
	ChunkAlignment int64 = 256 * 1024
	// OneDriveChunkAlignment is Microsoft Graph's required 320 KiB alignment for upload sessions.
	OneDriveChunkAlignment int64 = 320 * 1024

	// DefaultChunkSize is 10 MiB, an exact multiple of both 256 KiB (GDrive) and 320 KiB (OneDrive).
	DefaultChunkSize        int64 = 10 * 1024 * 1024
	DefaultLargeThreshold   int64 = 16 * 1024 * 1024
	DefaultLargeLaneWorkers int   = 2
	DefaultSmallLaneWorkers int   = 4
	DefaultMaxRetries       int   = 5
)

// Config holds runtime parameters for Cloud2Cloud migrations.
type Config struct {
	LargeLaneWorkers int
	SmallLaneWorkers int
	ChunkSize        int64
	LargeThreshold   int64
	Profile          string
	PrefetchChunks   bool
	TokenFilePath    string
	DBPath           string
	ExportGDocs      bool
	Overwrite        bool
	MaxRetries       int
	NoTUI            bool
}

// DefaultConfig returns safe defaults tuned for a 1–2GB RAM, 20GB disk VPS.
func DefaultConfig() (Config, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return Config{}, fmt.Errorf("resolve user home dir: %w", err)
	}
	baseDir := filepath.Join(homeDir, ".config", "c2c")
	return Config{
		LargeLaneWorkers: DefaultLargeLaneWorkers,
		SmallLaneWorkers: DefaultSmallLaneWorkers,
		ChunkSize:        DefaultChunkSize,
		LargeThreshold:   DefaultLargeThreshold,
		Profile:          ProfileAuto,
		TokenFilePath:    filepath.Join(baseDir, "tokens.json"),
		DBPath:           filepath.Join(baseDir, "c2c.db"),
		ExportGDocs:      false,
		Overwrite:        false,
		MaxRetries:       DefaultMaxRetries,
		NoTUI:            false,
	}, nil
}

// Validate checks invariants required for safe memory usage and Google Drive resumable alignment.
func (c Config) Validate() error {
	if c.LargeLaneWorkers <= 0 {
		return fmt.Errorf("large lane workers must be positive, got %d", c.LargeLaneWorkers)
	}
	if c.SmallLaneWorkers <= 0 {
		return fmt.Errorf("small lane workers must be positive, got %d", c.SmallLaneWorkers)
	}
	if c.ChunkSize <= 0 || c.ChunkSize%ChunkAlignment != 0 {
		return fmt.Errorf("chunk size %d must be a positive multiple of %d", c.ChunkSize, ChunkAlignment)
	}
	if c.LargeThreshold <= 0 {
		return fmt.Errorf("large threshold must be positive, got %d", c.LargeThreshold)
	}
	if c.MaxRetries < 0 {
		return fmt.Errorf("max retries cannot be negative, got %d", c.MaxRetries)
	}
	switch c.Profile {
	case "", ProfileAuto, ProfileLow, ProfileMedium, ProfileHigh:
	default:
		return fmt.Errorf("invalid profile %q (expected auto, low, medium, or high)", c.Profile)
	}
	if c.TokenFilePath == "" {
		return fmt.Errorf("token file path must not be empty")
	}
	if c.DBPath == "" {
		return fmt.Errorf("database path must not be empty")
	}
	return nil
}
