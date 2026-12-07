//go:build !linux && !darwin && !freebsd && !openbsd && !dragonfly && !windows

package receivefs

import (
	"errors"
	"syscall"
)

func (r *Root) AvailableBytes() (uint64, error) {
	return 0, errors.New("disk capacity query unavailable")
}
func IsNoSpace(err error) bool { return errors.Is(err, syscall.ENOSPC) }
