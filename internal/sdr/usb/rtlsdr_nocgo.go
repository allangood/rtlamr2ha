//go:build !cgo

package usb

// Builds without cgo have no librtlsdr: only --replay works.

// ListDevices reports that USB is not supported in this build.
func ListDevices() ([]DeviceInfo, error) { return nil, ErrNotSupported }

func openDevice(int) (device, error) { return nil, ErrNotSupported }
