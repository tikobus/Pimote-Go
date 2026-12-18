// Command pimote runs the Pimote HTTP/WebSocket server.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"pimote/internal/config"
	"pimote/internal/server"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "init":
			os.Exit(runInit(os.Args[2:]))
		case "start":
			os.Exit(runServer(os.Args[2:]))
		case "version", "--version", "-v":
			fmt.Println(config.Version)
			return
		case "help", "--help", "-h":
			usage()
			return
		}
	}
	os.Exit(runServer(os.Args[1:]))
}

func usage() {
	fmt.Fprintf(os.Stderr, `Usage:
  pimote [start] [--port <port>] [--loopback] [--root <path>...]
  pimote init [--root <path>...] [--port <port>] [--loopback] [--app-name <name>]

Config file: %s
`, config.ConfigPath())
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func runServer(args []string) int {
	fs := flag.NewFlagSet("pimote", flag.ContinueOnError)
	port := fs.Int("port", 0, "HTTP port (default from config or 3000)")
	loopback := fs.Bool("loopback", false, "Listen on 127.0.0.1 only")
	configPath := fs.String("config", "", "Config file path")
	var roots stringList
	fs.Var(&roots, "root", "Workspace scan root (repeatable)")
	fs.Usage = usage
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg, _, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if *port > 0 {
		cfg.Port = *port
	}
	if *loopback {
		cfg.Host = "127.0.0.1"
	}
	if len(roots) > 0 {
		cfg.Roots = roots
	}
	for i, r := range cfg.Roots {
		cfg.Roots[i] = config.ExpandHome(r)
	}
	cfg.Normalize()
	cfg.ApplyEnvOverrides()
	effectiveConfigPath := *configPath
	if effectiveConfigPath == "" {
		effectiveConfigPath = config.ConfigPath()
	}
	if err := config.EnsureVAPIDKeys(effectiveConfigPath, cfg); err != nil {
		log.Printf("[pimote] warning: %v", err)
	}
	if bin, err := cfg.ResolvePiBinary(); err == nil {
		cfg.PiBinary = bin
	} else {
		log.Printf("[pimote] warning: %v", err)
	}

	srv := server.New(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("[pimote] listening on %s (port %d, roots=%v)", displayHost(cfg), cfg.Port, cfg.Roots)
	if err := srv.ListenAndServe(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func displayHost(cfg *config.Config) string {
	if cfg.Host == "" {
		return "0.0.0.0"
	}
	return cfg.Host
}

func runInit(args []string) int {
	fs := flag.NewFlagSet("pimote init", flag.ContinueOnError)
	port := fs.Int("port", 0, "Default port")
	loopback := fs.Bool("loopback", false, "Listen on 127.0.0.1 by default")
	appName := fs.String("app-name", "", "Display name")
	configPath := fs.String("config", "", "Config file path")
	var roots stringList
	fs.Var(&roots, "root", "Workspace scan root (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	path := *configPath
	if path == "" {
		path = config.ConfigPath()
	}
	cfg, exists, err := config.Load(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	_ = exists
	if len(roots) > 0 {
		cfg.Roots = roots
	}
	if *port > 0 {
		cfg.Port = *port
	}
	if *loopback {
		cfg.Host = "127.0.0.1"
	}
	if *appName != "" {
		cfg.AppName = *appName
	}
	if err := config.Save(path, cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Printf("Wrote %s\n", path)
	if len(cfg.Roots) == 0 {
		fmt.Println("No roots configured yet; add one with: pimote init --root ~/projects")
	}
	return 0
}
