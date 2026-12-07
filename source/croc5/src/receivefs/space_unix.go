//go:build linux || darwin || freebsd || openbsd || dragonfly

package receivefs

import (
	"errors"
	"golang.org/x/sys/unix"
)

func (r *Root) AvailableBytes() (uint64, error) {
	f, err := r.root.Open(".")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &stat); err != nil {
		return 0, err
	}
	return uint64(stat.Bavail) * uint64(stat.Bsize), nil
}
func IsNoSpace(err error) bool { return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) }
