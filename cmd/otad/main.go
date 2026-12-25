package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/rf-s-ca-us/ota-device-service/internal/api"
	"github.com/rf-s-ca-us/ota-device-service/internal/cli"
	"github.com/rf-s-ca-us/ota-device-service/internal/config"
	"github.com/rf-s-ca-us/ota-device-service/internal/engine"
)

func main() {
	base := filepath.Base(os.Args[0])
	if base == "otactl" {
		os.Exit(cli.Run(os.Args[1:], os.Stdout, os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "ctl" {
		os.Exit(cli.Run(os.Args[2:], os.Stdout, os.Stderr))
	}

	fs := flag.NewFlagSet("otad", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath, "path to JSON configuration file")
	allowMissing := fs.Bool("allow-missing-config", false, "fall back to defaults when config file is missing")
	showVer := fs.Bool("version", false, "print version and exit")
	_ = fs.Parse(os.Args[1:])

	if *showVer {
		fmt.Println(engine.Version)
		return
	}

	cfg, err := config.Load(*cfgPath, *allowMissing)
	if err != nil {
		fmt.Fprintf(os.Stderr, "otad: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	eng := engine.New(cfg, engine.Options{})
	srv := api.NewServer(cfg.SocketPath, eng)
	if err := srv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "otad: %v\n", err)
		os.Exit(1)
	}
	eng.Start(ctx)

	<-ctx.Done()

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}
