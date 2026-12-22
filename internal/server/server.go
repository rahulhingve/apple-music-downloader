// Package server runs the whole backend in-process: it loads the config,
// opens the store, starts the job manager, the download pipeline, hooks and
// library sync, serves the HTTP API on a listener, and stops every component
// in order when its context ends. amdl serve (apps/amdl) wraps Run in a process; an
// embedding app such as the desktop app calls it with its own listener.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"amdl/internal/accounts"
	"amdl/internal/api"
	"amdl/internal/applelibrary"
	"amdl/internal/applemusic"
	"amdl/internal/browserturn"
	"amdl/internal/buildinfo"
	"amdl/internal/config"
	"amdl/internal/db"
	"amdl/internal/domain"
	"amdl/internal/drm"
	"amdl/internal/events"
	"amdl/internal/fontpack"
	"amdl/internal/hooks"
	"amdl/internal/jobs"
	"amdl/internal/librarysync"
	"amdl/internal/logging"
	"amdl/internal/media"
	"amdl/internal/outputrule"
	"amdl/internal/sysproc"
	"amdl/internal/themes"
	"amdl/internal/upgrade"
	"amdl/internal/usertoken"
	"amdl/internal/wasmconsole"
	"amdl/internal/webplayer"
	"amdl/internal/wrapper"

	"github.com/SyngUp/amcore-hiro-go/ampapi"
	"github.com/SyngUp/amcore-hiro-go/cdnhttp"
	"github.com/SyngUp/amcore-hiro-go/playback"
)

// LocalLibrary borrows the embedded backend's services. None of these
// capabilities adds a route to the HTTP service.
type LocalLibrary struct {
	Store        *db.Store
	Pool         *wrapper.Client
	Song         func(context.Context, string, string) (ampapi.Song, error)
	SongMotion   func(context.Context, string, string) (string, error)
	ResolveVideo func(context.Context, webplayer.VideoResolveRequest) (webplayer.VideoResolveResult, error)
	// CaptureVideoPolicy returns a guard for a briefly paused native decoder.
	// Reopen normally after a device or MV preference change.
	CaptureVideoPolicy   func() func() bool
	Hints                *playback.HintStore
	NewPlaybackTransport func() *cdnhttp.EdgeTransport
}

// AttachLocal returns a release function called before the backend closes.
type AttachLocal func(LocalLibrary) func()

// Options are what Run needs from its caller.
type Options struct {
	// ConfigPath is the optional config.yaml for bootstrap or file overrides.
	// A missing file is not an error; runtime settings live in amdl.db.
	ConfigPath string
	// Init are values seeded on first start when amdl.db has no saved config
	// yet (amdl serve --init).
	Init []config.Seed
	// SeedPortableJSON optionally seeds a brand-new amdl.db from a schema-v1
	// portable config export JSON ({"schema":1,"config":{...}}). Only portable
	// keys are accepted; once the database is initialized, existing settings
	// are preserved untouched.
	SeedPortableJSON []byte
	// Listen overrides server.listen from CLI flags (--listen).
	Listen string
	// DatabasePath overrides database.path from CLI flags (--db) or LocalMode.
	DatabasePath string
	// HooksPath is the optional hooks.yaml for read-only exec hooks and
	// one-time legacy webhook migration. A missing file is not an error.
	HooksPath string
	// LocalMode runs the per-user embedded backend (Desktop / amdl serve --local):
	// never creates config.yaml or hooks.yaml and migrates legacy client files
	// into amdl.db.
	LocalMode bool
	// LowPressure bounds speculative download track lookahead and remote wrapper
	// data concurrency to 1 for shared or rate-limited hosted deployments.
	LowPressure bool
	// DefaultTheme optionally overrides the built-in theme preset used before
	// the user persists an explicit theme choice (for example "album-glass").
	DefaultTheme string
	// LocalDownloadsDir and LocalTempDir are first-start defaults in LocalMode.
	LocalDownloadsDir string
	LocalTempDir      string
	// Listener is served when non-nil; otherwise Run listens on server.listen.
	// Run closes it.
	Listener net.Listener
	// Console serves the web console under /console/ (api.Deps.Console); nil
	// serves the API alone.
	Console http.Handler
	// WASMDir optionally points to a pre-built WebAssembly console bundle directory
	// (--wasm-dir / AMDL_WASM_DIR). When empty, on-demand downloads are stored
	// in a "wasm" directory next to database.path.
	WASMDir string
	// WASMBaseURL optionally overrides the release download base URL for
	// on-demand WebAssembly console installs (AMDL_WASM_BASE_URL).
	WASMBaseURL string
	// LogOutput receives the console log (logging.console); nil is stdout. A
	// client that embeds the backend and prints its own results there passes
	// another writer.
	LogOutput io.Writer
	// AccountsDir holds the native Apple Music accounts state directory. When
	// empty, it defaults to an "accounts" directory next to database.path.
	AccountsDir string
	// LegacyAccountsDir optionally points to an earlier local Hiro state
	// directory whose accounts are copied once into AccountsDir if empty.
	LegacyAccountsDir string
	// OnHandler, when non-nil, receives the live HTTP handler once the server
	// is ready to serve and nil as soon as shutdown starts (before HTTP drain).
	// Requests sent to that handler share the server's base context, EndStreams
	// hook, and graceful drain budget with TCP requests.
	OnHandler func(http.Handler)
	// OnCompleted delivers a committed job to the embedded host, never on
	// history reads or SSE replay.
	OnCompleted func(domain.Job, []domain.JobItem)
	// InProcOnly skips opening a TCP listener and serves requests exclusively
	// through OnHandler (used by the standalone browser Wasm app).
	InProcOnly  bool
	AttachLocal AttachLocal
}

// loggedError is an error Run has already written to the configured log.
type loggedError struct{ error }

func (e loggedError) Unwrap() error { return e.error }

// Logged reports whether err, returned by Run, is already in the configured
// log, so a caller does not print it a second time.
func Logged(err error) bool {
	var logged loggedError
	return errors.As(err, &logged)
}

// ErrRestart is what Run returns after POST /api/v1/system/restart stopped
// it: the caller runs it again, which reads config.yaml afresh. With a
// Listener in Options, the caller passes a new one on the same address.
var ErrRestart = errors.New("restart requested")

// Run starts the backend, serves until ctx ends, the HTTP server fails or a
// restart is requested, and then stops every component in shutdownSteps
// order. Every deferred close runs on every return path; a startup failure is
// returned, and a requested restart returns ErrRestart. Run sets the
// process's default slog logger to the configured one.
func Run(ctx context.Context, opts Options) (err error) {
	if opts.Listener != nil {
		// Covers the returns before Serve owns it; a second Close is harmless.
		defer func() { _ = opts.Listener.Close() }()
	}
	logOut := opts.LogOutput
	if logOut == nil {
		logOut = os.Stdout
	}
	bootstrapLogger := slog.New(slog.NewTextHandler(logOut, &slog.HandlerOptions{Level: slog.LevelInfo}))

	boot, err := bootstrapState(context.WithoutCancel(ctx), opts, bootstrapLogger)
	if err != nil {
		return err
	}
	store := boot.store
	cfg := boot.cfg

	// In a standalone browser the server shares the UI thread. Yield
	// between startup phases, outside transactions and before serving.
	browserturn.Yield(ctx)
	logSystem, err := logging.NewWithOptions(cfg.Logging, logging.Options{
		Console:  logOut,
		DiskPath: logging.DiagnosticLogPath(cfg.Database.Path),
	})
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("initialize logging: %w", err)
	}
	slog.SetDefault(logSystem.Logger)
	logger := logSystem.Logger.With("component", "main")
	defer func() {
		if cerr := logSystem.Close(); cerr != nil {
			logger.Warn("close diagnostic log file", "error", cerr)
		}
	}()
	defer closeLogged(logger, "close database", store.Close)
	if derr := logSystem.Flight.DiskError(); derr != nil {
		logger.Warn("diagnostic log persistence unavailable; keeping in-memory flight recorder only", "path", logSystem.Flight.DiskPath(), "error", derr)
	}

	if soft, limit, ok := sysproc.ApplyCgroupMemoryLimit(); ok {
		logger.Info("applied cgroup memory limit", "soft_limit_bytes", soft, "cgroup_limit_bytes", limit)
	}
	defer func() {
		if err != nil && !errors.Is(err, ErrRestart) {
			logger.Error("amdl backend stopped on error", "error", err)
			err = loggedError{err}
		}
	}()
	logger.Info("logging initialized", "level", cfg.Logging.Level, "database", cfg.Database.Path)
	for _, msg := range boot.migrationNotes {
		logger.Info(msg)
	}
	for _, msg := range boot.migrationWarns {
		logger.Warn(msg)
	}
	for _, ov := range boot.activeEnv {
		logger.Info("config key overridden by environment variable", "key", ov.Key, "variable", ov.Var)
	}
	for _, dropped := range boot.droppedKeys {
		logger.Warn("dropped removed key while migrating local config.yaml", "key", dropped, "see", config.UpgradeGuide)
	}
	for _, retired := range boot.retiredKeys {
		logger.Warn("config key is retired and ignored",
			"key", retired.Key, "replacement", retired.Replacement, "see", config.UpgradeGuide)
	}
	for _, ignored := range boot.ignoredDBKeys {
		logger.Warn("ignored unknown or non-editable runtime_config key in database", "key", ignored)
	}
	for _, name := range config.UnreadEnv(os.Environ()) {
		logger.Warn("unrecognized environment variable ignored",
			"variable", name, "see", config.UpgradeGuide)
	}
	if len(boot.ignoredHooks) > 0 {
		logger.Warn("webhook entries in hooks.yaml are ignored because webhooks are now managed in amdl.db; remove them from hooks.yaml to silence this warning",
			"webhooks", strings.Join(boot.ignoredHooks, ", "), "path", opts.HooksPath)
	}
	for _, name := range boot.hookCollisions {
		logger.Error("webhook in amdl.db collides with an exec hook of the same name in hooks.yaml; keeping the exec hook and skipping the webhook",
			"hook", name, "path", opts.HooksPath)
	}

	// Ensure download and temp directories exist using the resolved effective config.
	if err := os.MkdirAll(cfg.Download.DownloadsDir, 0o755); err != nil {
		return fmt.Errorf("create downloads dir: %w", err)
	}
	if err := os.MkdirAll(cfg.Download.TempDir, 0o755); err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	// Remove non-resumable scratch files a previous run left behind. Encrypted
	// resume-* checkpoints deliberately survive this sweep so recovered jobs can
	// continue their HLS transfer. Safe before any job has started because the
	// temp dir is single-writer.
	media.CleanupStaleTemp(cfg.Download.TempDir, logSystem.Logger.With("component", "media"))

	// One token provider serves downloads, lookups, wrapper status and library
	// sync, so all of them pick the same account's media-user-token.
	tokens := usertoken.New()
	if err := tokens.LoadManual(usertoken.StoreDir(cfg.Database.Path)); err != nil {
		logger.Warn("a media-user-token given in the console is unusable; ignoring it", "error", err.Error())
	}

	hub := events.NewHub()
	// cfgStore is the live runtime config backed by amdl.db with read-only
	// startup override layers (CLI > env > optional config.yaml > amdl.db > defaults).
	cfgStore := config.NewLayeredStore(cfg, config.LayeredStoreOptions{
		Backend:      store,
		DBBaseline:   boot.dbBaseline,
		FilePath:     boot.watchCfgPath,
		FileExists:   boot.activeCfgPath != "",
		FileExplicit: boot.fileExplicit,
		FileCfg:      boot.fileCfg,
		EnvOverrides: boot.envOverrides,
		CLIOverrides: boot.cliOverrides,
	})
	store.SetDownloadsDir(cfg.Download.DownloadsDir)
	store.FollowDownloadsDir(func() string { return cfgStore.Get().Download.DownloadsDir })
	browserturn.Yield(ctx)
	// Resume checkpoints of records deleted or runs gone while the server was
	// down: nothing resumes them.
	if owners, err := store.ResumeOwners(context.Background()); err != nil {
		logSystem.Logger.Warn("list resume owners; resume checkpoints kept", "error", err)
	} else {
		media.CleanupStaleResume(cfg.Download.TempDir, owners, logSystem.Logger.With("component", "media"))
	}
	browserturn.Yield(ctx)
	accountsDir := strings.TrimSpace(opts.AccountsDir)
	if accountsDir == "" {
		accountsDir = filepath.Join(filepath.Dir(cfg.Database.Path), "accounts")
	}
	keysDir := filepath.Join(filepath.Dir(cfg.Database.Path), "keys")
	proxyFn := func() string { return cfgStore.Get().Catalog.Proxy }
	hints := playback.NewHintStore()
	catalog := applemusic.NewCatalogClient(
		cfg.Catalog,
		logSystem.Logger.With("component", "catalog"),
		applemusic.WithProxy(proxyFn),
		applemusic.WithPlaybackHints(hints),
	)
	nativeHTTP := applemusic.NewProxyHTTPClient(max(cfg.Catalog.MaxParallelRequests, 16), proxyFn)
	sharedAMP := ampapi.NewClient(ampapi.Config{
		HTTPClient:             nativeHTTP,
		Logger:                 logSystem.Logger.With("component", "ampapi"),
		Language:               cfg.Catalog.Language,
		Gate:                   catalog.RequestGate(),
		DeveloperTokenProvider: catalog.WebTokenProvider(),
		TokenTTL:               cfg.Catalog.TokenTTL(),
	})
	maxRemoteParallel := 0
	if opts.LowPressure {
		maxRemoteParallel = 1
	}
	wrapperClient, err := wrapper.Open(accountsDir, wrapper.OpenOptions{
		KeyCacheDir:       keysDir,
		MigrateFrom:       strings.TrimSpace(opts.LegacyAccountsDir),
		HTTPClient:        nativeHTTP,
		AMPClient:         sharedAMP,
		Wrapper:           cfg.Wrapper,
		MaxRemoteParallel: maxRemoteParallel,
	})
	if err != nil {
		return fmt.Errorf("open native Apple Music engine: %w", err)
	}
	defer closeLogged(logger, "close native Apple Music engine", wrapperClient.Close)
	defer tokens.Close()
	tokens.UseNative(usertoken.NativeSource{
		Fetch:  wrapperClient.MusicTokenWithRefresh,
		Logger: logSystem.Logger.With("component", "usertoken"),
	})
	downloader := media.NewDownloader(cfgStore, tokens, catalog, wrapperClient, logSystem.Logger.With("component", "media"))
	if opts.LowPressure {
		downloader.SetLowPressure(true)
	}
	qualityService := media.NewQualityService(downloader)
	manager := jobs.NewManager(store, hub, downloader, cfg.Download.MaxRunningJobs, logSystem.Logger.With("component", "jobs"))
	manager.SetDownloadWindow(downloader.DownloadWindow)
	manager.SetOnCompleted(opts.OnCompleted)
	hookDispatcher := hooks.NewDispatcher(boot.hooksCfg, manager.Event, logSystem.Logger.With("component", "hooks"))
	manager.SetHooks(hookDispatcher)
	manager.SetConfig(cfgStore.Get)
	manager.SetCatalog(downloader)
	manager.SetStorefronts(tokens)
	accountService := accounts.New(store, wrapperClient, tokens, cfgStore.Get, logSystem.Logger.With("component", "accounts"))
	wrapperClient.SetSessionExpiredHandler(func(string) {
		accountService.Nudge()
	})
	wrapperClient.SetDeviceLimitHandler(func(string) {
		accountService.Nudge()
	})
	// Tokens and storefronts are known before the first discovery answers.
	// Startup store work runs to completion even if a signal has already
	// arrived, as recovery below does.
	if err := accountService.Load(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("read the accounts: %w", err)
	}
	// The library watcher adds album records through the same manager as the
	// REST API, so their runs are ordinary runs (same picker, same hooks).
	libraryWatcher := librarysync.New(cfgStore, tokens, accountService, catalog, store, manager, logSystem.Logger.With("component", "librarysync"))
	// The watcher and the token refresher get their own context so they keep
	// running while HTTP drains, and stop in their own step.
	backgroundCtx, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	// The Apple library cache never submits anything; it only reads.
	appleLibrary := applelibrary.NewSet(cfgStore, tokens, catalog, store, accountService, logSystem.Logger.With("component", "applelibrary"))
	accountService.OnChange(func() {
		appleLibrary.Refresh(backgroundCtx)
		hub.Invalidate(domain.StateAccounts, domain.StateWrapper, domain.StateLibrarySync, domain.StateSystem)
	})
	accountService.OnAlert(func(a accounts.Alert) {
		hookDispatcher.DispatchSystem(hooks.EventAccountAuthFailed, hooks.SystemPayload{
			Account: &hooks.AccountAlertPayload{
				AccountID:          a.AccountID,
				AccountName:        a.AccountName,
				Region:             a.Region,
				Reason:             a.Reason,
				NeedsLogin:         a.NeedsLogin,
				DeviceLimitReached: a.DeviceLimitReached,
			},
		})
	})
	libraryWatcher.SetOnChange(func() {
		hub.Invalidate(domain.StateLibrarySync)
	})
	libraryWatcher.SetOnFailure(func(f librarysync.FailureAlert) {
		hookDispatcher.DispatchSystem(hooks.EventLibrarySyncFailed, hooks.SystemPayload{
			LibrarySync: &hooks.LibrarySyncAlertPayload{
				AccountID:   f.AccountID,
				AccountName: f.AccountName,
				Region:      f.Region,
				Error:       f.Error,
			},
		})
	})
	if pruned, err := store.PruneDetachedHookEvents(context.WithoutCancel(ctx), time.Now().UTC().AddDate(0, 0, -90)); err != nil {
		logSystem.Logger.Warn("prune detached hook events", "error", err)
	} else if pruned > 0 {
		logSystem.Logger.Debug("pruned old detached hook events", "count", pruned)
	}
	logSystem.Store.SetOnError(func() {
		hub.Invalidate(domain.StateLogs)
	})

	var listener net.Listener
	if !(opts.InProcOnly && opts.OnHandler != nil) {
		listener = opts.Listener
		if listener == nil {
			if listener, err = net.Listen("tcp", cfg.Server.Listen); err != nil {
				return fmt.Errorf("listen on %s: %w", cfg.Server.Listen, err)
			}
		}
		// Serve owns the listener once it runs; this close covers the returns
		// before that, and a second Close only reports it was already closed.
		defer func() { _ = listener.Close() }()
	}

	// Startup store work runs to completion even if a signal has already
	// arrived; the wait loop below then goes straight to shutdown.
	startupCtx := context.WithoutCancel(ctx)
	if recovered, err := manager.RecoverUnfinished(startupCtx); err != nil {
		return fmt.Errorf("recover unfinished jobs: %w", err)
	} else if recovered > 0 {
		logger.Info("recovered unfinished jobs", "count", recovered)
	}

	httpHandlerCtx, cancelHTTPHandlers := context.WithCancel(context.Background())
	defer cancelHTTPHandlers()
	var activeHTTPHandlers sync.WaitGroup
	hooksEditor := hooks.NewEditor(dbHooksStore{s: store}, boot.execHooks, hookDispatcher)
	hooksEditor.SetHooksPath(opts.HooksPath)
	rulesManager, err := outputrule.NewManager(dbRulesStore{s: store}, boot.outputRules)
	if err != nil {
		return fmt.Errorf("initialize processing rules: %w", err)
	}
	downloader.SetRules(rulesManager)
	downloader.SetAlbumDirChecker(store)
	upgradeManager := upgrade.NewManager(
		store,
		logSystem.Logger.With("component", "upgrade"),
		&upgrade.FaststartTool{
			Store:        store,
			DownloadsDir: func() string { return cfgStore.Get().Download.DownloadsDir },
			FreeSpaceFn:  api.FreeDiskSpace,
		},
		&upgrade.ALACToFLACTool{
			Store:        store,
			DownloadsDir: func() string { return cfgStore.Get().Download.DownloadsDir },
			FreeSpaceFn:  api.FreeDiskSpace,
			Logger:       logSystem.Logger.With("component", "upgrade"),
			RefetchCoverJPEG: func(ctx context.Context, songID string) ([]byte, error) {
				cfgNow := cfgStore.Get()
				sf, _ := downloader.AccountStorefront(ctx)
				sf = strings.TrimSpace(sf)
				if sf == "" {
					sf = cfgNow.Catalog.DefaultStorefront
				}
				song, err := catalog.SongMetadata(ctx, sf, songID)
				if err != nil || strings.TrimSpace(song.ArtworkURL) == "" {
					return nil, err
				}
				return catalog.FetchCover(ctx, []string{song.ArtworkURL}, "jpg", cfgNow.Download.EffectiveEmbedCoverSize())
			},
		},
	)
	defer upgradeManager.Close()
	upgradeManager.SetOnTransition(func() {
		hub.Invalidate(domain.StateUpgrades)
	})
	var wasmMgr *wasmconsole.Manager
	var fontMgr *fontpack.Manager
	if opts.Console != nil {
		managedWASMDir := ""
		managedFontsDir := ""
		if dbDir := filepath.Dir(cfg.Database.Path); dbDir != "" && dbDir != "." {
			managedWASMDir = filepath.Join(dbDir, "wasm")
			managedFontsDir = filepath.Join(dbDir, "fonts")
		} else {
			managedWASMDir = "wasm"
			managedFontsDir = "fonts"
		}
		proxyFn := func() *url.URL {
			pu, err := config.ParseCatalogProxy(cfgStore.Get().Catalog.Proxy)
			if err != nil {
				return nil
			}
			return pu
		}
		wasmMgr = wasmconsole.NewManager(wasmconsole.Options{
			Version:    buildinfo.Get().Version,
			CustomDir:  opts.WASMDir,
			ManagedDir: managedWASMDir,
			BaseURL:    opts.WASMBaseURL,
			ProxyURL:   proxyFn,
			Logger:     logSystem.Logger.With("component", "http"),
		})
		defer wasmMgr.Close()
		fontMgr = fontpack.NewManager(fontpack.Options{
			Format:     fontpack.FormatWOFF2,
			ManagedDir: managedFontsDir,
			ProxyURL:   proxyFn,
			Logger:     logSystem.Logger.With("component", "http"),
		})
		defer fontMgr.Close()
	}
	// POST /api/v1/system/restart signals here; the wait below then stops
	// everything and Run returns ErrRestart for its caller to run it again.
	restart := make(chan struct{}, 1)
	var wasmSvc api.WASMConsoleService
	if wasmMgr != nil {
		wasmSvc = wasmMgr
	}
	var fontSvc api.FontPackService
	if fontMgr != nil {
		fontSvc = fontMgr
	}
	var songMotionFn func(context.Context, string, string) (string, error)
	mvPreviewFn := func(ctx context.Context, storefront, id string) (string, error) {
		sf := strings.TrimSpace(storefront)
		if sf == "" {
			sf, _ = downloader.AccountStorefront(ctx)
		}
		mv, err := catalog.MusicVideo(ctx, sf, id)
		if err != nil {
			return "", err
		}
		return mv.PreviewURL, nil
	}
	webPlayer := webplayer.New(webplayer.Config{
		Store: store,
		Pool:  wrapperClient,
		Song:  catalog.SongMetadata,
		SongMotion: func(ctx context.Context, storefront, id string) (string, error) {
			if songMotionFn == nil {
				return "", nil
			}
			return songMotionFn(ctx, storefront, id)
		},
		MusicVideoPreview: mvPreviewFn,
		EnhancedVideo: func(ctx context.Context, req webplayer.VideoResolveRequest) (webplayer.VideoResolveResult, error) {
			return downloader.ResolveHLSVideo(ctx, req, cfgStore.Get().Download)
		},
		Hints:                hints,
		NewPlaybackTransport: downloader.NewPlaybackTransport,
		Logger:               logSystem.Logger.With("component", "http"),
	})
	defer webPlayer.Close()
	themesDir := filepath.Join(filepath.Dir(cfg.Database.Path), "themes")
	themesStore, err := themes.NewStoreWithDefault(themesDir, opts.DefaultTheme)
	if err != nil {
		return fmt.Errorf("open themes store: %w", err)
	}
	drmDir := filepath.Join(filepath.Dir(cfg.Database.Path), "drm")
	// Reuse the server's catalog client (proxy, request budget and token refresh).
	probes := struct {
		*wrapper.Client
		*applemusic.CatalogClient
	}{wrapperClient, catalog}
	drmStore, err := drm.NewStore(drmDir, probes)
	if err != nil {
		return fmt.Errorf("open drm store: %w", err)
	}
	if err := drmStore.EnsureBuiltinPlayReady(); err != nil {
		return fmt.Errorf("seed built-in PlayReady device: %w", err)
	}
	defer drmStore.Close()
	downloader.SetDRM(drmStore, wrapperClient)
	apiServer, err := api.New(api.Deps{
		Config: cfgStore, Store: store, Hub: hub, Manager: manager,
		Logger: logSystem.Logger, Logging: logSystem,
		RuntimePressure: func() api.RuntimePressure {
			return api.RuntimePressure{Pressure: downloader.PressureSnapshot(), Catalog: catalog.PressureSnapshot()}
		},
		Wrapper: wrapperClient, Quality: qualityService, LibrarySync: libraryWatcher, Accounts: accountService,
		AppleLibrary: appleLibrary, Catalog: catalog, Tokens: tokens, Console: opts.Console, WASMConsole: wasmSvc, FontPack: fontSvc, Hooks: hooksEditor, Rules: rulesManager,
		Upgrades:          upgradeManager,
		Player:            webPlayer,
		Themes:            themesStore,
		DRM:               drmStore,
		AccountStorefront: downloader.AccountStorefront,
		Restart: func() {
			select {
			case restart <- struct{}{}:
			default: // one is already on its way
			}
		},
	})
	if err != nil {
		return fmt.Errorf("build api server: %w", err)
	}
	songMotionFn = apiServer.SongMotion
	downloader.SetMediaCDNSelector(apiServer)
	routes := apiServer.Routes()
	httpServer := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			activeHTTPHandlers.Add(1)
			defer activeHTTPHandlers.Done()
			routes.ServeHTTP(w, r)
		}),
		ErrorLog: slog.NewLogLogger(logSystem.Logger.With("component", "http").Handler(), slog.LevelError),
		// Request contexts derive from httpHandlerCtx, which shutdown cancels
		// after the drain as a backstop for handlers that outlive it.
		BaseContext:       func(net.Listener) context.Context { return httpHandlerCtx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
		// No WriteTimeout: SSE responses are long-lived on purpose and must
		// not be cut off by a whole-response deadline.
	}
	// SSE streams end as soon as Shutdown starts, so the drain waits only for
	// ordinary requests; clients reconnect and resume from Last-Event-ID.
	httpServer.RegisterOnShutdown(apiServer.EndStreams)

	// Workers live until shutdownSteps stops them with jobs.ErrShutdown, not
	// until the signal: cancelling Start's context would read as a user cancel.
	manager.Start(context.Background())
	var background sync.WaitGroup
	// Keeps the scraped music.apple.com web token warm, so requests never pay
	// the inline scrape.
	background.Go(func() { catalog.RunTokenRefresher(backgroundCtx) })
	if runtime.GOOS != "js" {
		background.Go(func() { apiServer.RunMediaCDNAuto(backgroundCtx) })
	}
	background.Go(func() { libraryWatcher.Run(backgroundCtx) })
	background.Go(func() { appleLibrary.Run(backgroundCtx) })
	background.Go(func() { accountService.Run(backgroundCtx) })
	var inproc *inprocGate
	if opts.OnHandler != nil {
		inproc = &inprocGate{
			baseCtx: httpHandlerCtx,
			handler: routes,
			active:  &activeHTTPHandlers,
		}
		opts.OnHandler(inproc)
	}
	var detach func()
	if opts.AttachLocal != nil {
		videoPrefs := func() [4]string {
			d := cfgStore.Get().Download
			return [4]string{d.MusicVideoQuality, d.MusicVideoCodec, d.MusicVideoAudio, d.MusicVideoDynamicRange}
		}
		detach = opts.AttachLocal(LocalLibrary{
			Store: store, Pool: wrapperClient, Song: catalog.SongMetadata, SongMotion: apiServer.SongMotion,
			ResolveVideo: webPlayer.ResolveVideo,
			CaptureVideoPolicy: func() func() bool {
				prefs, devices := videoPrefs(), drmStore.Snapshot().Credentials
				return func() bool { return prefs == videoPrefs() && slices.Equal(devices, drmStore.Snapshot().Credentials) }
			},
			Hints: hints, NewPlaybackTransport: downloader.NewPlaybackTransport,
		})
	}
	serveErr := make(chan error, 1)
	if listener != nil {
		go func() { serveErr <- httpServer.Serve(listener) }()
	}
	// Warm the scraped web-player JWT asynchronously after the HTTP listener is
	// serving, so the first catalog/search request does not block on scraping
	// music.apple.com. Skip in simulate mode and `go test` binaries so offline
	// runs and unit tests stay isolated.
	if !cfg.Simulate.Enabled && !testing.Testing() {
		background.Go(func() { catalog.WarmWebToken(backgroundCtx) })
	}
	if listener == nil {
		logger.Info("amdl backend serving in-process only")
	} else if opts.Console != nil {
		logger.Info("amdl backend listening", "addr", listener.Addr().String(), "console", consoleURL(listener.Addr().String()))
	} else {
		logger.Info("amdl backend listening", "addr", listener.Addr().String())
	}

	var runErr error
	select {
	case <-ctx.Done():
	case <-restart:
		logger.Info("restarting: stopping, then starting again from amdl.db")
		runErr = ErrRestart
	case err := <-serveErr:
		// Serve returns only on failure until Shutdown has been called.
		runErr = fmt.Errorf("http server: %w", err)
	}

	if detach != nil {
		detach()
	}
	var httpShutdown interface {
		Shutdown(context.Context) error
	} = httpServer
	if inproc != nil {
		httpShutdown = combinedHTTPShutdown{
			srv:       httpServer,
			inproc:    inproc,
			onHandler: opts.OnHandler,
		}
	}
	shutdownSteps{
		logger:           logger,
		timeouts:         defaultShutdownTimeouts,
		http:             httpShutdown,
		cancelHTTPBase:   cancelHTTPHandlers,
		waitHTTPHandlers: func(ctx context.Context) error { return waitGroup(ctx, &activeHTTPHandlers) },
		stopBackground:   stopBackground,
		waitBackground:   func(ctx context.Context) error { return waitGroup(ctx, &background) },
		jobs:             manager,
		downloader:       downloader,
		hooks:            hookDispatcher,
	}.run()
	return runErr
}

// closeLogged runs a deferred close and logs its error, which has no caller
// left to return to.
// consoleURL is where a browser on this machine opens the console of a
// backend listening on addr; a wildcard address becomes the loopback one.
func consoleURL(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr + "/console/"
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/console/"
}

func closeLogged(logger *slog.Logger, what string, closeFn func() error) {
	if err := closeFn(); err != nil {
		logger.Error(what, "error", err)
	}
}
