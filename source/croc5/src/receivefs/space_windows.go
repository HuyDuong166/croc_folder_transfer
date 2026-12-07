package receivefs

import (
	"errors"
	"golang.org/x/sys/windows"
)

func (r *Root) AvailableBytes() (uint64, error) {
	name, err := windows.UTF16PtrFromString(r.Name())
	if err != nil {
		return 0, err
	}
	var free uint64
	err = windows.GetDiskFreeSpaceEx(name, &free, nil, nil)
	return free, err
}
func IsNoSpace(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL)
}
