//go:build !cgo

package usb

import (
	"errors"
	"testing"
)

func TestNoUSBWithoutCgo(t *testing.T) {
	if _, err := ListDevices(); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("ListDevices = %v, want ErrNotSupported", err)
	}
	if _, err := openDevice(0); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("openDevice = %v, want ErrNotSupported", err)
	}
}
