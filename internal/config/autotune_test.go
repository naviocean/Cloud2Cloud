package config

import "testing"

func TestParseCgroupAndProcMemInfo(t *testing.T) {
	t.Parallel()

	if got := parseCgroupLimit("max\n"); got != 0 {
		t.Fatalf("expected 0 for max, got %d", got)
	}
	if got := parseCgroupLimit("9223372036854771712\n"); got != 0 {
		t.Fatalf("expected 0 for huge sentinel, got %d", got)
	}
	if got := parseCgroupLimit("1073741824\n"); got != 1073741824 {
		t.Fatalf("expected 1GiB, got %d", got)
	}

	memInfo := "MemTotal:        8123456 kB\nMemFree:         123456 kB\n"
	if got := parseProcMemInfo(memInfo); got != 8123456*1024 {
		t.Fatalf("unexpected MemTotal bytes: %d", got)
	}
}

func TestApplyHardwareProfileTiersAndOverrides(t *testing.T) {
	t.Parallel()

	t.Run("low RAM tier", func(t *testing.T) {
		t.Parallel()
		cfg, err := DefaultConfig()
		if err != nil {
			t.Fatal(err)
		}
		res := applyHardwareProfileWithRAM(&cfg, 1*gib, map[string]bool{})
		if res.Tier != ProfileLow || cfg.LargeLaneWorkers != 2 || cfg.ChunkSize != 10*mib || cfg.PrefetchChunks {
			t.Fatalf("unexpected low tier config: res=%+v cfg=%+v", res, cfg)
		}
	})

	t.Run("high RAM tier", func(t *testing.T) {
		t.Parallel()
		cfg, err := DefaultConfig()
		if err != nil {
			t.Fatal(err)
		}
		res := applyHardwareProfileWithRAM(&cfg, 8*gib, map[string]bool{})
		if res.Tier != ProfileHigh || cfg.LargeLaneWorkers != 4 || cfg.SmallLaneWorkers != 8 || cfg.ChunkSize != 20*mib || !cfg.PrefetchChunks {
			t.Fatalf("unexpected high tier config: res=%+v cfg=%+v", res, cfg)
		}
	})

	t.Run("explicit flags are preserved and 25pct budget clamps", func(t *testing.T) {
		t.Parallel()
		cfg, err := DefaultConfig()
		if err != nil {
			t.Fatal(err)
		}
		cfg.ChunkSize = 20 * mib
		res := applyHardwareProfileWithRAM(&cfg, 512*mib, map[string]bool{"chunk-size": true})
		if res.Tier != ProfileLow || cfg.ChunkSize != 20*mib {
			t.Fatalf("expected explicit chunk size 20MiB preserved, got %d", cfg.ChunkSize)
		}
		if estimatedBufferSlots(cfg)*cfg.ChunkSize > 512*mib/4 {
			t.Fatalf("buffer budget exceeded 25%% of 512MiB: slots=%d chunk=%d", estimatedBufferSlots(cfg), cfg.ChunkSize)
		}
	})
}
