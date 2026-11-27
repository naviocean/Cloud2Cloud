package ui

import (
	"fmt"
	"io"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/naviocean/cloud2cloud/internal/engine"
)

var (
	titleStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("63"))
	labelStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("244"))
	okStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	warnStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("214"))
)

type eventMsg engine.Event
type eventsClosedMsg struct{}

// DashboardModel renders live transfer progress in the terminal via bubbletea.
type DashboardModel struct {
	events      <-chan engine.Event
	cancel      func()
	startTime   time.Time
	jobID       string
	status      string
	activeFile  string
	activeLane  string
	totalFiles  int64
	doneFiles   int64
	totalBytes  int64
	doneBytes   int64
	message     string
	quitting    bool
}

// NewDashboardModel creates a bubbletea model consuming events from an Orchestrator run.
func NewDashboardModel(events <-chan engine.Event, cancel func()) DashboardModel {
	return DashboardModel{
		events:    events,
		cancel:    cancel,
		startTime: time.Now(),
		status:    "initializing",
	}
}

// Init starts listening for engine events.
func (m DashboardModel) Init() tea.Cmd {
	return waitForEvent(m.events)
}

// Update handles keyboard interrupts and incoming engine progress events.
func (m DashboardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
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
		if ev.JobID != "" {
			m.jobID = ev.JobID
		}
		if ev.Status != "" {
			m.status = ev.Status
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
		if ev.DoneBytes > 0 {
			m.doneBytes = ev.DoneBytes
		}
		if ev.FileName != "" {
			m.activeFile = ev.FileName
			if ev.IsLarge {
				m.activeLane = "LARGE"
			} else {
				m.activeLane = "SMALL"
			}
		}
		if ev.Message != "" {
			m.message = ev.Message
		}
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

// View formats the current migration dashboard.
func (m DashboardModel) View() string {
	elapsed := time.Since(m.startTime).Seconds()
	var speed float64
	if elapsed > 0.5 && m.doneBytes > 0 {
		speed = float64(m.doneBytes) / elapsed
	}
	pct := 0.0
	if m.totalBytes > 0 {
		pct = float64(m.doneBytes) * 100 / float64(m.totalBytes)
		if pct > 100 {
			pct = 100
		}
	}

	barWidth := 30
	filled := int(pct / 100 * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}
	bar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)

	var b strings.Builder
	b.WriteString(titleStyle.Render("Cloud2Cloud (c2c) — Zero-Disk Streaming"))
	b.WriteByte('\n')
	b.WriteString(fmt.Sprintf("%s %s   %s %s\n",
		labelStyle.Render("Job:"), m.jobID,
		labelStyle.Render("Status:"), okStyle.Render(m.status),
	))
	b.WriteString(fmt.Sprintf("[%s] %.1f%% (%s / %s)\n",
		bar, pct, FormatBytes(m.doneBytes), FormatBytes(m.totalBytes),
	))
	b.WriteString(fmt.Sprintf("%s %s/s   %s %d/%d\n",
		labelStyle.Render("Speed:"), FormatBytes(int64(speed)),
		labelStyle.Render("Files:"), m.doneFiles, m.totalFiles,
	))
	if m.activeFile != "" {
		b.WriteString(fmt.Sprintf("%s [%s] %s\n",
			labelStyle.Render("Active:"), m.activeLane, m.activeFile,
		))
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

func waitForEvent(events <-chan engine.Event) tea.Cmd {
	return func() tea.Msg {
		ev, ok := <-events
		if !ok {
			return eventsClosedMsg{}
		}
		return eventMsg(ev)
	}
}

// RunPlainLogger prints line-by-line progress when --no-tui is active.
func RunPlainLogger(events <-chan engine.Event, out io.Writer) {
	for ev := range events {
		switch ev.Kind {
		case engine.EventScanning:
			_, _ = fmt.Fprintf(out, "[%s] %s\n", ev.JobID, ev.Message)
		case engine.EventDiscovered:
			_, _ = fmt.Fprintf(out, "[%s] discovered %d file(s), %s\n", ev.JobID, ev.TotalFiles, FormatBytes(ev.TotalBytes))
		case engine.EventProgress:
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
