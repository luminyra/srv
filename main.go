package srv

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

// Main runs a command's main function and exits with the status its result
// calls for, so that main needs one line:
//
//	func main() { srv.Main(run) }
//
// run receives a context that ends on the first SIGINT or SIGTERM; a
// second signal exits at once, as with [SignalContext]. The exit status is:
//
//   - 0 when run returns nil, or an error that wraps [flag.ErrHelp], after
//     the flag package printed the help;
//   - 2 for an error marked with [UsageError], such as an invalid
//     configuration, printed to standard error as "command: error";
//   - 1 for any other error, logged with [slog.Default] at Error as
//     "stopped". A program that sets its logger with [slog.SetDefault]
//     gets this record in its own format.
func Main(run func(ctx context.Context) error) {
	ctx, stop := SignalContext(context.Background())
	code := exitCode(run(ctx), os.Stderr, slog.Default())
	stop()
	os.Exit(code)
}

// UsageError marks err as a mistake in how the command was invoked or
// configured, which [Main] reports on standard error with exit status 2.
// It returns nil for a nil err.
func UsageError(err error) error {
	if err == nil {
		return nil
	}
	return usageError{err}
}

type usageError struct{ err error }

func (e usageError) Error() string { return e.err.Error() }
func (e usageError) Unwrap() error { return e.err }

// exitCode reports err as Main does and returns the exit status.
func exitCode(err error, stderr io.Writer, logger *slog.Logger) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if _, ok := errors.AsType[usageError](err); ok {
		fmt.Fprintf(stderr, "%s: %v\n", filepath.Base(os.Args[0]), err)
		return 2
	}
	logger.Error("stopped", slog.Any("error", err))
	return 1
}
