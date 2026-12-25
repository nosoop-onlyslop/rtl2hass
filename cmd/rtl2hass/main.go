package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/nosoop-onlyslop/rtl2hass/internal/app"
	"github.com/nosoop-onlyslop/rtl2hass/internal/config"
	"github.com/nosoop-onlyslop/rtl2hass/internal/mappings"
	"github.com/nosoop-onlyslop/rtl2hass/internal/mqtt"
	"github.com/nosoop-onlyslop/rtl2hass/internal/store"
	"github.com/nosoop-onlyslop/rtl2hass/internal/web"
)

var version = "dev"

func main() {
	var (
		configPath = flag.String("config", "", "path to TOML config file (optional; defaults are used if omitted)")
		listen     = flag.String("listen", "", "override web.listen (e.g. 0.0.0.0:8080)")
		dbPath     = flag.String("db", "", "override storage.path")
		debug      = flag.Bool("debug", false, "enable debug logging")
		showVer    = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()

	if *showVer {
		os.Stdout.WriteString("rtl2hass " + version + "\n")
		return
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Error("load config failed", "err", err)
		os.Exit(1)
	}
	if *listen != "" {
		cfg.Web.Listen = *listen
	}
	if *dbPath != "" {
		cfg.Storage.Path = *dbPath
	}
	if err := cfg.Validate(); err != nil {
		log.Error("invalid config", "err", err)
		os.Exit(1)
	}

	if dir := filepath.Dir(cfg.Storage.Path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			log.Error("create database directory failed", "dir", dir, "err", err)
			os.Exit(1)
		}
	}
	st, err := store.Open(cfg.Storage.Path)
	if err != nil {
		log.Error("open store failed", "path", cfg.Storage.Path, "err", err)
		os.Exit(1)
	}
	defer st.Close()

	maps, err := mappings.Load()
	if err != nil {
		log.Error("load mappings failed", "err", err)
		os.Exit(1)
	}

	a := app.New(cfg, st, maps, log)
	mqttClient := mqtt.New(cfg, a, log)
	a.SetPublisher(mqttClient)

	webServer, err := web.New(a, log)
	if err != nil {
		log.Error("create web server failed", "err", err)
		os.Exit(1)
	}
	httpServer := &http.Server{
		Addr:              cfg.Web.Listen,
		Handler:           webServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mqttCtx, cancelMQTT := context.WithCancel(ctx)
	defer cancelMQTT()

	log.Info("starting rtl2hass", "version", version, "bridge", cfg.Bridge.ID, "listen", cfg.Web.Listen,
		"mqtt", cfg.MQTT.Host, "port", cfg.MQTT.Port, "rtl433_topic", cfg.MQTT.RTL433Topic)

	mqttErr := make(chan error, 1)
	go func() {
		mqttErr <- mqttClient.Run(mqttCtx)
	}()

	if cfg.Bridge.RepublishIntervalSeconds > 0 {
		interval := time.Duration(cfg.Bridge.RepublishIntervalSeconds) * time.Second
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if a.MQTTConnected() {
						a.ReconcileAll()
					}
				}
			}
		}()
	}

	httpErr := make(chan error, 1)
	go func() {
		err := httpServer.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		httpErr <- err
	}()

	mqttDone := false
	select {
	case <-ctx.Done():
		log.Info("shutdown requested")
	case err := <-httpErr:
		if err != nil {
			log.Error("web server failed", "err", err)
		}
		stop()
	case err := <-mqttErr:
		mqttDone = true
		if err != nil {
			log.Error("mqtt client stopped", "err", err)
		}
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Warn("http shutdown failed", "err", err)
	}
	cancelMQTT()
	if !mqttDone {
		select {
		case <-mqttErr:
		case <-time.After(5 * time.Second):
			log.Warn("timed out waiting for mqtt client shutdown")
		}
	}
	log.Info("stopped")
}
