package ui

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/naviocean/cloud2cloud/internal/engine"
)

const (
	speedWindow      = 10 * time.Second
	maxRecentLogs    = 12
	spinnerTickEvery = 150 * time.Millisecond
)

var (
	titleStyle  = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("63"))
	labelStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("244"))
	okStyle     = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	warnStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("214"))
	errStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("196"))
	accentStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("81"))
	panelBorder = lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(lipgloss.Color("238")).Padding(0, 1)
	spinnerDots = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
)

type eventMsg engine.Event
type eventsClosedMsg struct{}
type tickMsg time.Time

type speedSample struct {
	at    time.Time
	bytes int64
}

type workerSlot struct {
	id        string
	isLarge   bool
	state     string
	fileName  string
	fileBytes int64
	fileSize  int64
}

// DashboardModel renders a full-screen 2-column transfer dashboard in the terminal via bubbletea.
type DashboardModel struct {
	events       <-chan engine.Event
	cancel       func()
	startTime    time.Time
	width        int
	height       int
	spinIdx      int
	jobID        string
	status       string
	srcLabel     string
	dstLabel     string
	scanFolders  int64
	scanPhase    string
	scanPath     string
	scanFile     string
	totalFiles   int64
	doneFiles    int64
	skippedFiles int64
	failedFiles  int64
	totalBytes   int64
	doneBytes    int64
	message      string
	workers      map[string]workerSlot
	logs         []string
	samples      []speedSample
	quitting     bool
}

// NewDashboardModel creates a bubbletea model consuming events from an Orchestrator run.
func NewDashboardModel(events <-chan engine.Event, cancel func()) DashboardModel {
	return DashboardModel{
		events:    events,
		cancel:    cancel,
		startTime: time.Now(),
		width:     104,
		height:    28,
		status:    "initializing",
		workers:   make(map[string]workerSlot),
	}
}

// Init starts listening for engine events and animation ticks.
func (m DashboardModel) Init() tea.Cmd {
	return tea.Batch(waitForEvent(m.events), tickCmd())
}

// Update handles terminal resizes, keyboard interrupts, ticks, and engine events.
func (m DashboardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		return m, nil
	case tickMsg:
		m.spinIdx = (m.spinIdx + 1) % len(spinnerDots)
		m.pruneSpeedSamples(time.Time(msg))
		if m.quitting {
			return m, nil
		}
		return m, tickCmd()
	case tea.KeyMsg:
		switch msg.String() {
		case "ctrl+c", "q":
			m.quitting = true
			m.message = "Stopping gracefully and flushing checkpoints..."
			if m.cancel != nil {
				m.cancel()
			}
			return m, tea.Quit
		}
	case eventMsg:
		ev := engine.Event(msg)
		m.applyEvent(ev)
		if ev.Kind == engine.EventFinished {
			m.quitting = true
			return m, tea.Quit
		}
		return m, waitForEvent(m.events)
	case eventsClosedMsg:
		m.quitting = true
		return m, tea.Quit
	}
	return m, nil
}

func (m *DashboardModel) applyEvent(ev engine.Event) {
	now := time.Now()
	if ev.JobID != "" {
		m.jobID = ev.JobID
	}
	if ev.Status != "" {
		m.status = ev.Status
	}
	if ev.SrcLabel != "" {
		m.srcLabel = ev.SrcLabel
	}
	if ev.DstLabel != "" {
		m.dstLabel = ev.DstLabel
	}
	if ev.TotalFiles > 0 {
		m.totalFiles = ev.TotalFiles
	}
	if ev.TotalBytes > 0 {
		m.totalBytes = ev.TotalBytes
	}
	if ev.DoneFiles > 0 {
		m.doneFiles = ev.DoneFiles
	}
	if ev.SkippedFiles > 0 {
		m.skippedFiles = ev.SkippedFiles
	}
	if ev.FailedFiles > 0 {
		m.failedFiles = ev.FailedFiles
	}
	if ev.DoneBytes > 0 {
		m.doneBytes = ev.DoneBytes
	}
	if ev.BytesDelta > 0 {
		m.samples = append(m.samples, speedSample{at: now, bytes: ev.BytesDelta})
		m.pruneSpeedSamples(now)
	}

	switch ev.Kind {
	case engine.EventScanning:
		if ev.ScanFolders > 0 {
			m.scanFolders = ev.ScanFolders
		}
		if ev.ScanPhase != "" {
			m.scanPhase = ev.ScanPhase
		}
		if ev.Message != "" {
			m.scanPath = ev.Message
		}
		if ev.FileName != "" {
			m.scanFile = ev.FileName
		}
	case engine.EventDiscovered:
		m.appendLog(fmt.Sprintf("%s Discovered %d file(s) (%s, %d skipped)",
			okStyle.Render("✓"), ev.TotalFiles, FormatBytes(ev.TotalBytes), ev.SkippedFiles))
	case engine.EventProgress:
		slotID := ev.WorkerID
		if slotID == "" {
			if ev.IsLarge {
				slotID = "LARGE"
			} else {
				slotID = "SMALL"
			}
		}
		state := ev.WorkerState
		if state == "" {
			state = "transferring"
		}
		if state == "idle" {
			m.workers[slotID] = workerSlot{id: slotID, isLarge: ev.IsLarge, state: "idle"}
		} else {
			m.workers[slotID] = workerSlot{
				id:        slotID,
				isLarge:   ev.IsLarge,
				state:     state,
				fileName:  ev.FileName,
				fileBytes: ev.FileBytes,
				fileSize:  ev.FileSize,
			}
		}
		switch state {
		case "done":
			m.appendLog(fmt.Sprintf("%s [%s] %s (%s)", okStyle.Render("✓"), slotID, ev.FileName, FormatBytes(ev.FileSize)))
		case "skipped":
			m.appendLog(fmt.Sprintf("%s [%s] %s (skipped)", warnStyle.Render("⊘"), slotID, ev.FileName))
		case "failed":
			m.appendLog(fmt.Sprintf("%s [%s] %s: %s", errStyle.Render("✗"), slotID, ev.FileName, truncateText(ev.Message, 48)))
		}
	case engine.EventFinished:
		if ev.Message != "" {
			m.message = ev.Message
			m.appendLog(fmt.Sprintf("%s %s", accentStyle.Render("■"), ev.Message))
		}
	}
}

func (m *DashboardModel) appendLog(line string) {
	ts := time.Now().Format("15:04:05")
	m.logs = append(m.logs, fmt.Sprintf("%s %s", labelStyle.Render(ts), line))
	if len(m.logs) > maxRecentLogs {
		m.logs = m.logs[len(m.logs)-maxRecentLogs:]
	}
}

func (m *DashboardModel) pruneSpeedSamples(now time.Time) {
	cutoff := now.Add(-speedWindow)
	idx := 0
	for idx < len(m.samples) && m.samples[idx].at.Before(cutoff) {
		idx++
	}
	if idx > 0 {
		m.samples = m.samples[idx:]
	}
}

func (m DashboardModel) rollingSpeed() float64 {
	if len(m.samples) == 0 {
		return 0
	}
	var total int64
	for _, s := range m.samples {
		total += s.bytes
	}
	span := time.Since(m.samples[0].at).Seconds()
	if span < 1.0 {
		span = 1.0
	}
	if span > speedWindow.Seconds() {
		span = speedWindow.Seconds()
	}
	return float64(total) / span
}

// View formats the full-screen 2-column migration dashboard.
func (m DashboardModel) View() string {
	w := m.width
	if w < 60 {
		w = 60
	}
	elapsed := time.Since(m.startTime).Truncate(time.Second)
	speed := m.rollingSpeed()

	pct := 0.0
	if m.totalBytes > 0 {
		pct = float64(m.doneBytes) * 100 / float64(m.totalBytes)
		if pct > 100 {
			pct = 100
		}
	}

	etaStr := "--:--"
	if speed > 0 && m.totalBytes > m.doneBytes {
		remSec := int64(float64(m.totalBytes-m.doneBytes) / speed)
		etaStr = formatDuration(time.Duration(remSec) * time.Second)
	} else if m.totalBytes > 0 && m.doneBytes >= m.totalBytes {
		etaStr = "00:00"
	}

	spin := spinnerDots[m.spinIdx%len(spinnerDots)]
	statusBadge := okStyle.Render(m.status)
	if m.status == "scanning" || m.status == "running" {
		statusBadge = accentStyle.Render(spin + " " + m.status)
	}

	var b strings.Builder
	b.WriteString(titleStyle.Render("Cloud2Cloud (c2c) — Zero-Disk Streaming"))
	b.WriteString("   ")
	b.WriteString(fmt.Sprintf("%s %s   %s %s   %s %s\n",
		labelStyle.Render("Job:"), m.jobID,
		labelStyle.Render("Status:"), statusBadge,
		labelStyle.Render("Elapsed:"), formatDuration(elapsed),
	))
	if m.srcLabel != "" || m.dstLabel != "" {
		b.WriteString(fmt.Sprintf("%s %s %s %s\n",
			labelStyle.Render("Route:"), m.srcLabel, labelStyle.Render("→"), m.dstLabel,
		))
	}

	barWidth := min(48, max(20, w-40))
	filled := int(pct / 100 * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}
	bar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)

	b.WriteString(fmt.Sprintf("[%s] %5.1f%% (%s / %s)\n",
		bar, pct, FormatBytes(m.doneBytes), FormatBytes(m.totalBytes),
	))
	b.WriteString(fmt.Sprintf("%s %s/s   %s %s   %s %d/%d",
		labelStyle.Render("Speed (10s):"), FormatBytes(int64(speed)),
		labelStyle.Render("ETA:"), etaStr,
		labelStyle.Render("Files:"), m.doneFiles, m.totalFiles,
	))
	if m.skippedFiles > 0 || m.failedFiles > 0 {
		b.WriteString(fmt.Sprintf("   %s %d   %s %d",
			warnStyle.Render("Skipped:"), m.skippedFiles,
			errStyle.Render("Failed:"), m.failedFiles,
		))
	}
	b.WriteString("\n\n")

	leftBody := m.renderLeftPanel(spin)
	rightBody := m.renderRightPanel()

	if w >= 88 {
		colWidth := (w - 6) / 2
		leftBox := panelBorder.Width(colWidth).Render(leftBody)
		rightBox := panelBorder.Width(colWidth).Render(rightBody)
		b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, leftBox, " ", rightBox))
		b.WriteByte('\n')
	} else {
		boxW := w - 2
		b.WriteString(panelBorder.Width(boxW).Render(leftBody))
		b.WriteByte('\n')
		b.WriteString(panelBorder.Width(boxW).Render(rightBody))
		b.WriteByte('\n')
	}

	if m.message != "" {
		b.WriteString(warnStyle.Render(m.message))
		b.WriteByte('\n')
	}
	if !m.quitting {
		b.WriteString(labelStyle.Render("Press q or Ctrl+C to pause & save checkpoint"))
		b.WriteByte('\n')
	}
	return b.String()
}

func (m DashboardModel) renderLeftPanel(spin string) string {
	var b strings.Builder
	if m.status == "scanning" || m.status == "initializing" {
		b.WriteString(accentStyle.Render(spin + " Discovery & Collision Check"))
		b.WriteByte('\n')
		phase := m.scanPhase
		if phase == "" {
			phase = "listing"
		}
		b.WriteString(fmt.Sprintf("%s %s\n", labelStyle.Render("Phase:  "), phase))
		b.WriteString(fmt.Sprintf("%s %s\n", labelStyle.Render("Folder: "), truncateText(m.scanPath, 40)))
		if m.scanFile != "" {
			b.WriteString(fmt.Sprintf("%s %s\n", labelStyle.Render("Item:   "), truncateText(m.scanFile, 40)))
		}
		b.WriteString(fmt.Sprintf("%s %d folders · %d files · %s\n",
			labelStyle.Render("Found:  "), m.scanFolders, m.totalFiles, FormatBytes(m.totalBytes),
		))
		if m.skippedFiles > 0 {
			b.WriteString(fmt.Sprintf("%s %d already matched\n", warnStyle.Render("Skipped:"), m.skippedFiles))
		}
		return strings.TrimRight(b.String(), "\n")
	}

	b.WriteString(accentStyle.Render("Active Workers"))
	b.WriteByte('\n')
	if len(m.workers) == 0 {
		b.WriteString(labelStyle.Render("Waiting for workers..."))
		return b.String()
	}

	keys := make([]string, 0, len(m.workers))
	for k := range m.workers {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		ws := m.workers[k]
		if ws.state == "idle" {
			b.WriteString(fmt.Sprintf("[%s] %s\n", ws.id, labelStyle.Render("idle")))
			continue
		}
		pctStr := ""
		if ws.fileSize > 0 {
			p := float64(ws.fileBytes) * 100 / float64(ws.fileSize)
			if p > 100 {
				p = 100
			}
			pctStr = fmt.Sprintf(" (%s/%s · %.0f%%)", FormatBytes(ws.fileBytes), FormatBytes(ws.fileSize), p)
		}
		b.WriteString(fmt.Sprintf("[%s] %s%s\n", ws.id, truncateText(ws.fileName, 26), labelStyle.Render(pctStr)))
	}
	return strings.TrimRight(b.String(), "\n")
}

func (m DashboardModel) renderRightPanel() string {
	var b strings.Builder
	b.WriteString(accentStyle.Render("Recent Activity"))
	b.WriteByte('\n')
	if len(m.logs) == 0 {
		b.WriteString(labelStyle.Render("No completed events yet..."))
		return b.String()
	}
	for _, line := range m.logs {
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return strings.TrimRight(b.String(), "\n")
}

func tickCmd() tea.Cmd {
	return tea.Tick(spinnerTickEvery, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func waitForEvent(events <-chan engine.Event) tea.Cmd {
	return func() tea.Msg {
		ev, ok := <-events
		if !ok {
			return eventsClosedMsg{}
		}
		return eventMsg(ev)
	}
}

func formatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	sec := int64(d.Seconds())
	h := sec / 3600
	m := (sec % 3600) / 60
	s := sec % 60
	if h > 0 {
		return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func truncateText(s string, maxLen int) string {
	if maxLen <= 3 || len(s) <= maxLen {
		return s
	}
	return "..." + s[len(s)-(maxLen-3):]
}

// RunPlainLogger prints line-by-line progress when --no-tui is active.
func RunPlainLogger(events <-chan engine.Event, out io.Writer) {
	for ev := range events {
		switch ev.Kind {
		case engine.EventScanning:
			if ev.ScanFolders <= 1 {
				_, _ = fmt.Fprintf(out, "[%s] %s\n", ev.JobID, ev.Message)
			}
		case engine.EventDiscovered:
			_, _ = fmt.Fprintf(out, "[%s] discovered %d file(s), %s\n", ev.JobID, ev.TotalFiles, FormatBytes(ev.TotalBytes))
		case engine.EventProgress:
			if ev.BytesDelta <= 0 {
				continue
			}
			lane := "SMALL"
			if ev.IsLarge {
				lane = "LARGE"
			}
			_, _ = fmt.Fprintf(out, "[%s] [%s] %s (+%s, total %s/%s)\n",
				ev.JobID, lane, ev.FileName, FormatBytes(ev.BytesDelta), FormatBytes(ev.DoneBytes), FormatBytes(ev.TotalBytes))
		case engine.EventFinished:
			_, _ = fmt.Fprintf(out, "[%s] finished (%s): %s\n", ev.JobID, ev.Status, ev.Message)
		}
	}
}

// FormatBytes formats a byte count into human-readable IEC units.
func FormatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB"}
	val := float64(n)
	for _, u := range units {
		val /= 1024
		if val < 1024 {
			return fmt.Sprintf("%.1f %s", val, u)
		}
	}
	return fmt.Sprintf("%.1f PiB", val/1024)
}
