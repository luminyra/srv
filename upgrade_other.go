//go:build !unix

package srv

import (
	"context"
	"os"
)

const upgradeSupported = false

// inherit finds nothing: only Unix passes listeners to a new process.
func inherit() (map[listenKey][]*os.File, *os.File, error) { return nil, nil, nil }

func (u *Upgrader) dupListeners() ([]int, []listenKey, error) { return nil, nil, ErrUpgradeUnsupported }

func (u *Upgrader) spawn(context.Context, []int, []listenKey) error { return ErrUpgradeUnsupported }
