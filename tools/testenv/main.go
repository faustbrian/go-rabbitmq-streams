// Command testenv starts the throwaway Docker services that this
// repository's integration tests need, runs one command with the services'
// connection settings added to its environment, removes the services again
// and exits with the command's status.
//
//	testenv -services=postgresql,valkey -- go test -tags=integration ./...
//	testenv -services=opensearch -opensearch-images=scripts/opensearch-images.env -- go test ...
//
// Services: postgresql, valkey, valkey-tls, redis, nats, nsq, rabbitmq,
// rabbitstream-standalone, rabbitstream and opensearch. opensearch needs
// -opensearch-images, the digest-pinned image lock. The services package is
// copied unchanged from the go-library-tools fixtures that CI used before, so
// tests see the same images, topology and variables. Docker must be running.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/faustbrian/go-rabbitmq-streams/tools/testenv/services"
)

// cleanupTimeout bounds removing the services after the command finished.
const cleanupTimeout = 2 * time.Minute

func main() {
	os.Exit(run())
}

func run() int {
	serviceList := flag.String("services", "", "comma-separated services to start")
	imageLock := flag.String("opensearch-images", "", "OpenSearch image lock file, required for opensearch")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: testenv -services=a,b [-opensearch-images=file] -- command [args]")
		flag.PrintDefaults()
	}
	flag.Parse()
	command := flag.Args()
	if *serviceList == "" || len(command) == 0 {
		flag.Usage()
		return 2
	}
	names := strings.Split(*serviceList, ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	workspace, err := os.MkdirTemp("", "testenv-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "testenv: create workspace: %v\n", err)
		return 1
	}
	defer removeWorkspace(workspace)

	manager := services.Manager{Process: process, Workspace: workspace}
	if slices.Contains(names, "opensearch") {
		if *imageLock == "" {
			fmt.Fprintln(os.Stderr, "testenv: opensearch requires -opensearch-images")
			return 2
		}
		images, err := readImageLock(*imageLock)
		if err != nil {
			fmt.Fprintf(os.Stderr, "testenv: %v\n", err)
			return 1
		}
		manager.OpenSearch = &images
	}

	lease, err := manager.Start(ctx, names)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testenv: start services: %v\n", err)
		return 1
	}
	identities := lease.Identities()
	for _, name := range slices.Sorted(maps.Keys(identities)) {
		fmt.Fprintf(os.Stderr, "testenv: started %s (%s)\n", name, identities[name])
	}

	status := runCommand(ctx, command, lease.Environment())

	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := lease.Close(cleanup); err != nil {
		fmt.Fprintf(os.Stderr, "testenv: remove services: %v\n", err)
		if status == 0 {
			status = 1
		}
	}
	return status
}

// runCommand runs the command with the service environment added and returns
// its exit status.
func runCommand(ctx context.Context, command []string, environment map[string]string) int {
	// #nosec G204 -- the command is the caller's own argument list.
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Env = withEnvironment(environment)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	// Let the command handle an interrupt itself before it is killed.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 30 * time.Second
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit) && exit.ExitCode() > 0:
		return exit.ExitCode()
	default:
		fmt.Fprintf(os.Stderr, "testenv: run %s: %v\n", command[0], err)
		return 1
	}
}

// process runs one command for the services package, which passes only the
// variables a docker command needs on top of this process's environment.
func process(ctx context.Context, name string, args []string, environment map[string]string, stdout, stderr io.Writer) error {
	// #nosec G204 -- the services package runs fixed docker commands.
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = withEnvironment(environment)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	return cmd.Run()
}

func withEnvironment(extra map[string]string) []string {
	environment := os.Environ()
	for _, name := range slices.Sorted(maps.Keys(extra)) {
		environment = append(environment, name+"="+extra[name])
	}
	return environment
}

func readImageLock(path string) (services.OpenSearchImages, error) {
	// #nosec G304 -- the lock path is the caller's own argument.
	file, err := os.Open(path)
	if err != nil {
		return services.OpenSearchImages{}, fmt.Errorf("read OpenSearch image lock: %w", err)
	}
	defer file.Close()
	images, err := services.ParseOpenSearchImages(file)
	if err != nil {
		return services.OpenSearchImages{}, fmt.Errorf("parse OpenSearch image lock %s: %w", path, err)
	}
	return images, nil
}

func removeWorkspace(path string) {
	if err := os.RemoveAll(path); err != nil {
		fmt.Fprintf(os.Stderr, "testenv: remove workspace: %v\n", err)
	}
}
