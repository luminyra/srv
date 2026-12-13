package srv

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestExitCode(t *testing.T) {
	for _, tc := range []struct {
		err            error
		code           int
		stderr, logged string
	}{
		{nil, 0, "", ""},
		{fmt.Errorf("parse: %w", flag.ErrHelp), 0, "", ""},
		{UsageError(fmt.Errorf("parse: %w", flag.ErrHelp)), 0, "", ""},
		{UsageError(errors.New("smtp.from is required")), 2, ": smtp.from is required\n", ""},
		{fmt.Errorf("start: %w", UsageError(errors.New("bad flag"))), 2, ": start: bad flag\n", ""},
		{errors.New("database down"), 1, "", `level=ERROR msg=stopped error="database down"`},
	} {
		var stderr, logs bytes.Buffer
		code := exitCode(tc.err, &stderr, slog.New(slog.NewTextHandler(&logs, nil)))
		if code != tc.code || !strings.HasSuffix(stderr.String(), tc.stderr) || (tc.stderr == "") != (stderr.Len() == 0) ||
			!strings.Contains(logs.String(), tc.logged) || (tc.logged == "") != (logs.Len() == 0) {
			t.Errorf("%v: code %d, stderr %q, logs %q", tc.err, code, stderr.String(), logs.String())
		}
	}
}

func TestUsageError(t *testing.T) {
	if UsageError(nil) != nil {
		t.Fatal("UsageError(nil) is not nil")
	}
	cause := errors.New("x")
	if err := UsageError(cause); !errors.Is(err, cause) || err.Error() != "x" {
		t.Fatalf("err = %v", err)
	}
}
