// Command protobase-changes follows the app databases its config lists.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
)

// version is set at release builds with -ldflags "-X main.version=<version>".
var version = "dev"

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "protobase-changes:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("protobase-changes", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "path of the JSON config listing the apps to follow")
	showVersion := flags.Bool("version", false, "print the version and exit")
	runMigrate := flags.Bool("migrate", false, "apply the schema of the app databases and destination stores and exit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *showVersion {
		return printVersion(stdout)
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	read := func() (config.Config, error) { return readConfig(*configPath) }
	cfg, err := read()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *runMigrate {
		ss, err := stores(cfg)
		if err != nil {
			return err
		}
		defer closeStores(ss)
		return migrate(ctx, cfg, ss)
	}

	hangups := make(chan os.Signal, 1)
	signal.Notify(hangups, syscall.SIGHUP)
	defer signal.Stop(hangups)
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	err = serveAndFollow(ctx, cfg, hangups, read, log)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func readConfig(path string) (config.Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return config.Config{}, err
	}
	defer f.Close()
	return config.Parse(f)
}

// serveAndFollow runs the apps of cfg and serves them until ctx ends, an
// archiver fails or the endpoints fail. On each reload it switches to the
// config read returns, and keeps running as it was when that one is invalid.
func serveAndFollow(ctx context.Context, cfg config.Config, reloads <-chan os.Signal, read func() (config.Config, error), log *slog.Logger) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	f := newFleet(cfg.Listen, log, cancel)
	defer f.stop()
	if err := f.apply(ctx, cfg); err != nil {
		return err
	}
	listened := make(chan error, 1)
	go func() { listened <- listen(ctx, cfg.Listen, f.server.Handler()) }()
	for {
		select {
		case err := <-listened:
			// The endpoints failed, or ctx ended and they stopped.
			cancel(err)
			return context.Cause(ctx)
		case <-reloads:
			f.reload(ctx, read)
		}
	}
}

func printVersion(w io.Writer) error {
	_, err := fmt.Fprintln(w, version)
	return err
}
