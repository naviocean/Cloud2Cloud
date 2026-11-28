package ui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"text/tabwriter"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/naviocean/cloud2cloud/internal/auth"
	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/engine"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/provider/gdrive"
	"github.com/naviocean/cloud2cloud/internal/provider/local"
	"github.com/naviocean/cloud2cloud/internal/provider/onedrive"
	"github.com/naviocean/cloud2cloud/internal/store"
	"github.com/spf13/cobra"
	"golang.org/x/oauth2"
)

const localSourceProfile = "local"

// Version is injected at build time via -ldflags "-X github.com/naviocean/cloud2cloud/internal/ui.Version=vX.Y.Z".
var Version = "dev"

// NewRootCmd builds the c2c CLI command tree.
func NewRootCmd(cfg *config.Config) *cobra.Command {
	root := &cobra.Command{
		Use:     "c2c",
		Short:   "Zero-disk streaming migration between OneDrive and Google Drive",
		Version: Version,
	}
	root.PersistentFlags().StringVar(&cfg.TokenFilePath, "tokens", cfg.TokenFilePath, "path to OAuth token store")
	root.PersistentFlags().StringVar(&cfg.DBPath, "db", cfg.DBPath, "path to SQLite checkpoint database")

	root.AddCommand(
		newAuthCmd(cfg),
		newDrivesCmd(cfg),
		newSyncCmd(cfg),
		newResumeCmd(cfg),
		newStatusCmd(cfg),
	)
	return root
}

func newAuthCmd(cfg *config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "auth",
		Short: "Manage OAuth2 cloud account profiles",
	}
	cmd.AddCommand(
		newAuthAddCmd(cfg),
		newAuthListCmd(cfg),
		newAuthRemoveCmd(cfg),
	)
	return cmd
}

func newAuthAddCmd(cfg *config.Config) *cobra.Command {
	var providerName, clientID, clientSecret, tenantID, redirectURL string

	cmd := &cobra.Command{
		Use:   "add <profile-name>",
		Short: "Authenticate and store a named cloud account profile",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := strings.TrimSpace(args[0])
			if name == "" {
				return errors.New("profile name cannot be empty")
			}
			if strings.EqualFold(name, localSourceProfile) {
				return errors.New(`profile name "local" is reserved for local filesystem source`)
			}
			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}

			switch providerName {
			case auth.ProviderGDrive:
				if clientID == "" {
					clientID = os.Getenv("C2C_GDRIVE_CLIENT_ID")
				}
				if clientSecret == "" {
					clientSecret = os.Getenv("C2C_GDRIVE_CLIENT_SECRET")
				}
				if clientID == "" {
					return errors.New("--client-id (or C2C_GDRIVE_CLIENT_ID) is required for Google Drive")
				}
				oauthCfg := auth.GDriveOAuthConfig(clientID, clientSecret, redirectURL)
				tok, err := auth.AuthenticateGDriveHeadless(cmd.Context(), oauthCfg, cmd.InOrStdin(), cmd.OutOrStdout())
				if err != nil {
					return err
				}
				if err := ts.Put(auth.Profile{
					Name:         name,
					Provider:     auth.ProviderGDrive,
					ClientID:     clientID,
					ClientSecret: clientSecret,
					Token:        tok,
				}); err != nil {
					return err
				}
			case auth.ProviderOneDrive:
				if clientID == "" {
					clientID = os.Getenv("C2C_ONEDRIVE_CLIENT_ID")
				}
				if clientSecret == "" {
					clientSecret = os.Getenv("C2C_ONEDRIVE_CLIENT_SECRET")
				}
				if clientID == "" {
					return errors.New("--client-id (or C2C_ONEDRIVE_CLIENT_ID) is required for OneDrive")
				}
				if tenantID == "" {
					tenantID = "common"
				}
				dc := auth.DeviceFlowClient{}
				tok, err := auth.AuthenticateOneDriveDeviceCode(cmd.Context(), dc, clientID, tenantID, cmd.OutOrStdout())
				if err != nil {
					return err
				}
				if err := ts.Put(auth.Profile{
					Name:         name,
					Provider:     auth.ProviderOneDrive,
					ClientID:     clientID,
					ClientSecret: clientSecret,
					TenantID:     tenantID,
					Token:        tok,
				}); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported provider %q (expected gdrive or onedrive)", providerName)
			}

			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Saved profile %q (%s) to %s\n", name, providerName, cfg.TokenFilePath)
			return nil
		},
	}

	cmd.Flags().StringVar(&providerName, "provider", "", "cloud provider: gdrive or onedrive")
	cmd.Flags().StringVar(&clientID, "client-id", "", "OAuth2 client ID")
	cmd.Flags().StringVar(&clientSecret, "client-secret", "", "OAuth2 client secret (optional for PKCE/device flow)")
	cmd.Flags().StringVar(&tenantID, "tenant-id", "common", "Microsoft Entra tenant ID for OneDrive")
	cmd.Flags().StringVar(&redirectURL, "redirect-url", "http://localhost:8085/callback", "OAuth2 redirect URI")
	_ = cmd.MarkFlagRequired("provider")
	return cmd
}

func newAuthListCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List configured cloud account profiles",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}
			profiles := ts.List()
			if len(profiles) == 0 {
				_, _ = fmt.Fprintln(cmd.OutOrStdout(), "No profiles configured. Run: c2c auth add <name> --provider gdrive|onedrive")
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "PROFILE\tPROVIDER\tTOKEN EXPIRY")
			for _, p := range profiles {
				exp := "n/a"
				if p.Token != nil && !p.Token.Expiry.IsZero() {
					exp = p.Token.Expiry.Format(time.RFC3339)
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\n", p.Name, p.Provider, exp)
			}
			return tw.Flush()
		},
	}
}

func newAuthRemoveCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "remove <profile-name>",
		Short: "Remove a stored cloud account profile",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}
			if err := ts.Remove(args[0]); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Removed profile %q\n", args[0])
			return nil
		},
	}
}

func newSyncCmd(cfg *config.Config) *cobra.Command {
	var srcDriveID, dstDriveID string

	cmd := &cobra.Command{
		Use:   "sync <src-profile>:<path> <dst-profile>:<path>",
		Short: "Stream files directly from source cloud to Google Drive without disk caching",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			tuneRes := applyHardwareTuning(cmd, cfg)
			if err := cfg.Validate(); err != nil {
				return err
			}
			if tuneRes.AppliedMemLimit == 0 {
				warnIfNoGOMEMLIMIT(cmd.ErrOrStderr())
			}

			srcProfileName, srcPath, err := ParseRemoteRef(args[0])
			if err != nil {
				return fmt.Errorf("invalid source %q: %w", args[0], err)
			}
			dstProfileName, dstPath, err := ParseRemoteRef(args[1])
			if err != nil {
				return fmt.Errorf("invalid destination %q: %w", args[1], err)
			}
			if strings.EqualFold(dstProfileName, localSourceProfile) {
				return errors.New("local destination is not supported; local:/path can only be used as source")
			}

			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}
			srcProf, err := resolveSourceProfile(ts, srcProfileName)
			if err != nil {
				return err
			}
			dstProf, err := ts.Get(dstProfileName)
			if err != nil {
				return err
			}
			srcClient, dstClient, err := buildProviders(cmd.Context(), ts, srcProf, dstProf, srcDriveID, dstDriveID)
			if err != nil {
				return err
			}
			if err := validateProviderChunkAlignment(*cfg, dstProf.Provider); err != nil {
				return err
			}

			st, err := store.Open(cmd.Context(), cfg.DBPath)
			if err != nil {
				return err
			}
			defer st.Close()

			orch := engine.NewOrchestrator(*cfg, st, srcClient, dstClient)
			orch.SetDriveIDs(srcDriveID, dstDriveID)
			return executeWithUI(cmd.Context(), cfg.NoTUI, cmd.OutOrStdout(), func(runCtx context.Context, events chan<- engine.Event) error {
				jobID, runErr := orch.StartSync(runCtx, srcProf.Name, srcProf.Provider, srcPath, dstProf.Name, dstProf.Provider, dstPath, events)
				if jobID != "" && runErr != nil {
					_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "Job %s stopped (%v). Resume with: c2c resume %s\n", jobID, runErr, jobID)
				}
				return runErr
			})
		},
	}

	bindTransferFlags(cmd, cfg)
	cmd.Flags().StringVar(&srcDriveID, "src-drive-id", "", "Google Shared Drive ID for source (when source is gdrive)")
	cmd.Flags().StringVar(&dstDriveID, "dst-drive-id", "", "Google Shared Drive ID for destination")
	return cmd
}

func newDrivesCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "drives <gdrive-profile>",
		Short: "List Google Shared Drives accessible to a Google Drive profile",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}
			prof, err := ts.Get(args[0])
			if err != nil {
				return err
			}
			if prof.Provider != auth.ProviderGDrive {
				return fmt.Errorf("profile %q uses provider %q (only gdrive supports Shared Drives)", prof.Name, prof.Provider)
			}
			httpClient, err := oauthHTTPClient(cmd.Context(), ts, prof)
			if err != nil {
				return err
			}
			drives, err := gdrive.NewClient(httpClient).ListSharedDrives(cmd.Context())
			if err != nil {
				return err
			}
			if len(drives) == 0 {
				_, _ = fmt.Fprintln(cmd.OutOrStdout(), "No Shared Drives found for this account.")
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "DRIVE ID\tNAME")
			for _, d := range drives {
				_, _ = fmt.Fprintf(tw, "%s\t%s\n", d.ID, d.Name)
			}
			return tw.Flush()
		},
	}
}

func newResumeCmd(cfg *config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "resume <job-id>",
		Short: "Resume an interrupted or quota-paused migration job",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			tuneRes := applyHardwareTuning(cmd, cfg)
			if err := cfg.Validate(); err != nil {
				return err
			}
			if tuneRes.AppliedMemLimit == 0 {
				warnIfNoGOMEMLIMIT(cmd.ErrOrStderr())
			}

			st, err := store.Open(cmd.Context(), cfg.DBPath)
			if err != nil {
				return err
			}
			defer st.Close()

			job, err := st.GetJob(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			ts, err := auth.NewTokenStore(cfg.TokenFilePath)
			if err != nil {
				return err
			}
			srcProf, err := resolveSourceProfile(ts, job.SrcProfile)
			if err != nil {
				return err
			}
			dstProf, err := ts.Get(job.DstProfile)
			if err != nil {
				return err
			}
			srcClient, dstClient, err := buildProviders(cmd.Context(), ts, srcProf, dstProf, job.SrcDriveID, job.DstDriveID)
			if err != nil {
				return err
			}
			if err := validateProviderChunkAlignment(*cfg, dstProf.Provider); err != nil {
				return err
			}

			orch := engine.NewOrchestrator(*cfg, st, srcClient, dstClient)
			orch.SetDriveIDs(job.SrcDriveID, job.DstDriveID)
			return executeWithUI(cmd.Context(), cfg.NoTUI, cmd.OutOrStdout(), func(runCtx context.Context, events chan<- engine.Event) error {
				return orch.ResumeJob(runCtx, job.ID, events)
			})
		},
	}

	bindTransferFlags(cmd, cfg)
	return cmd
}

func newStatusCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "status [job-id]",
		Short: "Show migration job status and checkpoint counts",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := store.Open(cmd.Context(), cfg.DBPath)
			if err != nil {
				return err
			}
			defer st.Close()

			if len(args) == 1 {
				job, err := st.GetJob(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				counts, err := st.GetJobFileCounts(cmd.Context(), job.ID)
				if err != nil {
					return err
				}
				_, _ = fmt.Fprintf(cmd.OutOrStdout(),
					"Job: %s\nRoute: %s:%s -> %s:%s\nStatus: %s\nBytes: %s / %s\nFiles: total=%d pending=%d running=%d done=%d skipped=%d failed=%d\n",
					job.ID, job.SrcProfile, job.SrcRootID, job.DstProfile, job.DstRootID,
					job.Status, FormatBytes(job.DoneBytes), FormatBytes(job.TotalBytes),
					job.TotalFiles, counts.Pending, counts.Running, counts.Done, counts.Skipped, counts.Failed,
				)
				return nil
			}

			jobs, err := st.ListJobs(cmd.Context())
			if err != nil {
				return err
			}
			if len(jobs) == 0 {
				_, _ = fmt.Fprintln(cmd.OutOrStdout(), "No migration jobs found.")
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "JOB ID\tSTATUS\tFILES\tTRANSFERRED\tROUTE")
			for _, j := range jobs {
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%d/%d\t%s/%s\t%s -> %s\n",
					j.ID, j.Status, j.DoneFiles, j.TotalFiles,
					FormatBytes(j.DoneBytes), FormatBytes(j.TotalBytes),
					j.SrcProfile, j.DstProfile,
				)
			}
			return tw.Flush()
		},
	}
}

func bindTransferFlags(cmd *cobra.Command, cfg *config.Config) {
	cmd.Flags().StringVar(&cfg.Profile, "profile", cfg.Profile, "hardware tuning profile: auto, low, medium, or high")
	cmd.Flags().Int64Var(&cfg.ChunkSize, "chunk-size", cfg.ChunkSize, "resumable chunk size in bytes (multiple of 256KiB)")
	cmd.Flags().IntVar(&cfg.LargeLaneWorkers, "large-workers", cfg.LargeLaneWorkers, "concurrent workers for large files")
	cmd.Flags().IntVar(&cfg.SmallLaneWorkers, "small-workers", cfg.SmallLaneWorkers, "concurrent workers for small files")
	cmd.Flags().BoolVar(&cfg.ExportGDocs, "export-gdocs", cfg.ExportGDocs, "export Google Docs/Sheets/Slides to Office formats")
	cmd.Flags().BoolVar(&cfg.Overwrite, "overwrite", cfg.Overwrite, "overwrite destination files even when name and size match")
	cmd.Flags().BoolVar(&cfg.NoTUI, "no-tui", cfg.NoTUI, "disable interactive TUI and print plain log lines")
}

func applyHardwareTuning(cmd *cobra.Command, cfg *config.Config) config.TuneResult {
	explicit := map[string]bool{
		"chunk-size":    cmd.Flags().Changed("chunk-size"),
		"large-workers": cmd.Flags().Changed("large-workers"),
		"small-workers": cmd.Flags().Changed("small-workers"),
	}
	return config.ApplyHardwareProfile(cfg, explicit)
}

// ParseRemoteRef splits "<profile>:<path>" into profile and path.
func ParseRemoteRef(ref string) (string, string, error) {
	idx := strings.Index(ref, ":")
	if idx <= 0 {
		return "", "", errors.New("expected <profile>:<path>")
	}
	profile := strings.TrimSpace(ref[:idx])
	path := strings.TrimSpace(ref[idx+1:])
	if profile == "" {
		return "", "", errors.New("profile name cannot be empty")
	}
	if path == "" {
		path = "root"
	}
	return profile, path, nil
}

func resolveSourceProfile(ts *auth.TokenStore, profileName string) (auth.Profile, error) {
	if strings.EqualFold(profileName, localSourceProfile) {
		return auth.Profile{Name: localSourceProfile, Provider: localSourceProfile}, nil
	}
	return ts.Get(profileName)
}

func buildProviders(ctx context.Context, ts *auth.TokenStore, srcProf, dstProf auth.Profile, srcDriveID, dstDriveID string) (provider.Source, provider.Dest, error) {
	if srcDriveID != "" && srcProf.Provider != auth.ProviderGDrive {
		return nil, nil, fmt.Errorf("--src-drive-id is only supported when source provider is gdrive, got %q", srcProf.Provider)
	}
	if dstDriveID != "" && dstProf.Provider != auth.ProviderGDrive {
		return nil, nil, fmt.Errorf("--dst-drive-id is only supported when destination provider is gdrive, got %q", dstProf.Provider)
	}

	var src provider.Source
	if srcProf.Provider == localSourceProfile {
		src = local.NewClient()
	} else {
		srcClient, err := oauthHTTPClient(ctx, ts, srcProf)
		if err != nil {
			return nil, nil, fmt.Errorf("source auth %q: %w", srcProf.Name, err)
		}
		switch srcProf.Provider {
		case auth.ProviderGDrive:
			var opts []gdrive.Option
			if srcDriveID != "" {
				opts = append(opts, gdrive.WithDriveID(srcDriveID))
			}
			src = gdrive.NewClient(srcClient, opts...)
		case auth.ProviderOneDrive:
			src = onedrive.NewClient(srcClient)
		default:
			return nil, nil, fmt.Errorf("unsupported source provider %q", srcProf.Provider)
		}
	}

	dstClient, err := oauthHTTPClient(ctx, ts, dstProf)
	if err != nil {
		return nil, nil, fmt.Errorf("dest auth %q: %w", dstProf.Name, err)
	}

	var dst provider.Dest
	switch dstProf.Provider {
	case auth.ProviderGDrive:
		var dstOpts []gdrive.Option
		if dstDriveID != "" {
			dstOpts = append(dstOpts, gdrive.WithDriveID(dstDriveID))
		}
		dst = gdrive.NewClient(dstClient, dstOpts...)
	case auth.ProviderOneDrive:
		dst = onedrive.NewClient(dstClient)
	default:
		return nil, nil, fmt.Errorf("unsupported destination provider %q", dstProf.Provider)
	}
	return src, dst, nil
}

func validateProviderChunkAlignment(cfg config.Config, dstProvider string) error {
	if dstProvider == auth.ProviderOneDrive && cfg.ChunkSize%config.OneDriveChunkAlignment != 0 {
		return fmt.Errorf("chunk size %d must be a multiple of %d (320KiB) when destination is onedrive", cfg.ChunkSize, config.OneDriveChunkAlignment)
	}
	return nil
}

func oauthHTTPClient(ctx context.Context, ts *auth.TokenStore, prof auth.Profile) (*http.Client, error) {
	if prof.Token == nil {
		return nil, fmt.Errorf("profile %q has no stored token", prof.Name)
	}
	var oauthCfg *oauth2.Config
	switch prof.Provider {
	case auth.ProviderGDrive:
		oauthCfg = auth.GDriveOAuthConfig(prof.ClientID, prof.ClientSecret, "")
	case auth.ProviderOneDrive:
		oauthCfg = auth.OneDriveOAuthConfig(prof.ClientID, prof.ClientSecret, prof.TenantID, "")
	default:
		return nil, fmt.Errorf("unsupported provider %q", prof.Provider)
	}
	baseSrc := oauthCfg.TokenSource(ctx, prof.Token)
	persistSrc := auth.NewPersistTokenSource(ts, prof.Name, prof.Token, baseSrc)
	return oauth2.NewClient(ctx, persistSrc), nil
}

func executeWithUI(ctx context.Context, noTUI bool, out io.Writer, runFn func(context.Context, chan<- engine.Event) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	events := make(chan engine.Event, 64)
	errCh := make(chan error, 1)

	go func() {
		defer close(events)
		errCh <- runFn(runCtx, events)
	}()

	if noTUI || !isTerminal(os.Stdout) {
		RunPlainLogger(events, out)
		return <-errCh
	}

	prog := tea.NewProgram(NewDashboardModel(events, cancel), tea.WithOutput(out), tea.WithAltScreen())
	if _, tuiErr := prog.Run(); tuiErr != nil {
		cancel()
		<-errCh
		return tuiErr
	}
	return <-errCh
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return (info.Mode() & os.ModeCharDevice) != 0
}

func warnIfNoGOMEMLIMIT(errOut io.Writer) {
	if runtime.GOOS == "linux" && os.Getenv("GOMEMLIMIT") == "" {
		_, _ = fmt.Fprintln(errOut, "Tip: set GOMEMLIMIT=900MiB (1GB VPS) or GOMEMLIMIT=1500MiB (2GB VPS) to prevent Linux OOM kills.")
	}
}
