package config

import (
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

const (
	ProfileAuto   = "auto"
	ProfileLow    = "low"
	ProfileMedium = "medium"
	ProfileHigh   = "high"

	gib = int64(1024 * 1024 * 1024)
	mib = int64(1024 * 1024)
)

// TuneResult describes the hardware-aware profile applied at runtime.
type TuneResult struct {
	EffectiveRAMBytes int64
	Tier              string
	AppliedMemLimit   int64
}

// ApplyHardwareProfile tunes workers, chunk size, prefetching, and Go memory soft-limit
// based on cgroup/host RAM and explicit CLI overrides.
func ApplyHardwareProfile(cfg *Config, explicitFlags map[string]bool) TuneResult {
	ramBytes := DetectEffectiveMemoryBytes()
	return applyHardwareProfileWithRAM(cfg, ramBytes, explicitFlags)
}

func applyHardwareProfileWithRAM(cfg *Config, ramBytes int64, explicitFlags map[string]bool) TuneResult {
	res := TuneResult{
		EffectiveRAMBytes: ramBytes,
	}

	if os.Getenv("GOMEMLIMIT") == "" && ramBytes > 0 {
		limit := ramBytes * 3 / 4
		debug.SetMemoryLimit(limit)
		res.AppliedMemLimit = limit
	}

	tier := strings.ToLower(strings.TrimSpace(cfg.Profile))
	if tier == "" || tier == ProfileAuto {
		switch {
		case ramBytes > 0 && ramBytes <= 3*gib/2:
			tier = ProfileLow
		case ramBytes > 3*gib/2 && ramBytes <= 4*gib:
			tier = ProfileMedium
		case ramBytes > 4*gib:
			tier = ProfileHigh
		default:
			tier = ProfileLow
		}
	}
	res.Tier = tier

	var targetLarge, targetSmall int
	var targetChunk int64
	var targetPrefetch bool

	switch tier {
	case ProfileHigh:
		targetLarge = 4
		targetSmall = 8
		targetChunk = 20 * mib
		targetPrefetch = true
	case ProfileMedium:
		targetLarge = 3
		targetSmall = 6
		targetChunk = 10 * mib
		targetPrefetch = true
	default:
		targetLarge = 2
		targetSmall = 4
		targetChunk = 10 * mib
		targetPrefetch = false
	}

	if !explicitFlags["large-workers"] {
		cfg.LargeLaneWorkers = targetLarge
	}
	if !explicitFlags["small-workers"] {
		cfg.SmallLaneWorkers = targetSmall
	}
	if !explicitFlags["chunk-size"] {
		cfg.ChunkSize = targetChunk
	}
	cfg.PrefetchChunks = targetPrefetch

	// Enforce transfer buffer budget <= 25% of effective RAM.
	if ramBytes > 0 && cfg.ChunkSize > 0 {
		maxBudget := ramBytes / 4
		slots := estimatedBufferSlots(*cfg)
		for slots*cfg.ChunkSize > maxBudget && (cfg.LargeLaneWorkers > 1 || cfg.SmallLaneWorkers > 2) {
			if cfg.PrefetchChunks && cfg.LargeLaneWorkers <= 2 {
				cfg.PrefetchChunks = false
			} else if cfg.LargeLaneWorkers > 1 {
				cfg.LargeLaneWorkers--
			} else if cfg.SmallLaneWorkers > 2 {
				cfg.SmallLaneWorkers--
			}
			slots = estimatedBufferSlots(*cfg)
		}
	}

	return res
}

func estimatedBufferSlots(cfg Config) int64 {
	largeSlots := int64(cfg.LargeLaneWorkers)
	if cfg.PrefetchChunks {
		largeSlots *= 2
	}
	// Small lane reserves at least 2 slots in the bounded pool.
	smallSlots := int64(min(cfg.SmallLaneWorkers, 2))
	if smallSlots < 2 {
		smallSlots = 2
	}
	return largeSlots + smallSlots
}

// DetectEffectiveMemoryBytes returns the container cgroup memory limit if constrained,
// otherwise the host physical RAM in bytes (0 if unavailable).
func DetectEffectiveMemoryBytes() int64 {
	hostRAM := detectHostMemoryBytes()
	cgRAM := detectCgroupMemoryBytes()
	if cgRAM > 0 && (hostRAM == 0 || cgRAM < hostRAM) {
		return cgRAM
	}
	return hostRAM
}

func detectCgroupMemoryBytes() int64 {
	if raw, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		if v := parseCgroupLimit(string(raw)); v > 0 {
			return v
		}
	}
	if raw, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
		if v := parseCgroupLimit(string(raw)); v > 0 {
			return v
		}
	}
	return 0
}

func parseCgroupLimit(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "max" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0
	}
	// Ignore kernel "unlimited" sentinel values (>= 1 EiB / 2^60).
	if v >= (1 << 60) {
		return 0
	}
	return v
}

func detectHostMemoryBytes() int64 {
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		if v := parseProcMemInfo(string(raw)); v > 0 {
			return v
		}
	}
	if runtime.GOOS == "darwin" {
		if out, err := exec.Command("sysctl", "-n", "hw.memsize").Output(); err == nil {
			if v, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); err == nil && v > 0 {
				return v
			}
		}
	}
	return 0
}

func parseProcMemInfo(raw string) int64 {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || kb <= 0 {
			return 0
		}
		return kb * 1024
	}
	return 0
}
