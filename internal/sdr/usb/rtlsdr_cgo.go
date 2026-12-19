//go:build cgo

package usb

/*
#cgo pkg-config: librtlsdr
#include <stdint.h>
#include <stdlib.h>
#include <rtl-sdr.h>

// Implemented in Go (callback_cgo.go).
extern void goRtlsdrCallback(unsigned char *buf, uint32_t len, uintptr_t handle);

static void rtlsdr_trampoline(unsigned char *buf, uint32_t len, void *ctx) {
	goRtlsdrCallback(buf, len, (uintptr_t)ctx);
}

// For tests: invoke the trampoline exactly as librtlsdr's read_async does.
static void rtlsdr_trampoline_test(unsigned char *buf, uint32_t len, uintptr_t handle) {
	rtlsdr_trampoline(buf, len, (void *)handle);
}

// read_async with librtlsdr's default buffer count and size (as rtl_tcp).
static int rtlsdr_read_async_go(rtlsdr_dev_t *dev, uintptr_t handle) {
	return rtlsdr_read_async(dev, rtlsdr_trampoline, (void *)handle, 0, 0);
}
*/
import "C"

import (
	"fmt"
	"runtime/cgo"
	"unsafe"
)

// ListDevices returns the RTL-SDR dongles librtlsdr can see.
func ListDevices() ([]DeviceInfo, error) {
	n := int(C.rtlsdr_get_device_count())
	devices := make([]DeviceInfo, 0, n)
	for i := 0; i < n; i++ {
		info := DeviceInfo{Index: i, Name: C.GoString(C.rtlsdr_get_device_name(C.uint32_t(i)))}
		var manufacturer, product, serial [256]C.char
		if C.rtlsdr_get_device_usb_strings(C.uint32_t(i), &manufacturer[0], &product[0], &serial[0]) == 0 {
			info.Manufacturer = C.GoString(&manufacturer[0])
			info.Product = C.GoString(&product[0])
			info.Serial = C.GoString(&serial[0])
		}
		devices = append(devices, info)
	}
	return devices, nil
}

// rtlsdrDevice is an open dongle.
type rtlsdrDevice struct {
	dev *C.rtlsdr_dev_t
}

func openDevice(index int) (device, error) {
	devices, _ := ListDevices()
	if len(devices) == 0 {
		return nil, ErrNoDevice
	}
	if index < 0 || index >= len(devices) {
		return nil, fmt.Errorf("RTL-SDR device_id %d not found: %d dongle(s) present (device_id counts from 0)",
			index, len(devices))
	}
	var dev *C.rtlsdr_dev_t
	// gocritic sees cgo's generated pointer check for &dev, not this code.
	rc := C.rtlsdr_open(&dev, C.uint32_t(index)) //nolint:gocritic // false positive on cgo-generated code
	if rc < 0 {
		return nil, fmt.Errorf("open RTL-SDR #%d (%s): librtlsdr error %d: %s",
			index, devices[index].Name, int(rc), openHint(int(rc)))
	}
	return &rtlsdrDevice{dev: dev}, nil
}

// openHint explains common libusb errors returned by rtlsdr_open.
func openHint(rc int) string {
	switch rc {
	case -3: // LIBUSB_ERROR_ACCESS
		return "permission denied (the container or user needs access to the USB device)"
	case -6: // LIBUSB_ERROR_BUSY
		return "device busy (used by another program such as rtl_tcp, or by the kernel DVB driver)"
	case -4: // LIBUSB_ERROR_NO_DEVICE
		return "device disappeared (unplugged?)"
	}
	return "is it used by another program, or not passed through to the container?"
}

func check(rc C.int) error {
	if rc < 0 {
		return fmt.Errorf("librtlsdr error %d", int(rc))
	}
	return nil
}

func (d *rtlsdrDevice) SetSampleRate(rate uint32) error {
	return check(C.rtlsdr_set_sample_rate(d.dev, C.uint32_t(rate)))
}

func (d *rtlsdrDevice) SetCenterFreq(hz uint32) error {
	return check(C.rtlsdr_set_center_freq(d.dev, C.uint32_t(hz)))
}

func (d *rtlsdrDevice) SetFreqCorrection(ppm int) error {
	return check(C.rtlsdr_set_freq_correction(d.dev, C.int(ppm)))
}

func (d *rtlsdrDevice) SetTunerGainMode(manual bool) error {
	m := 0
	if manual {
		m = 1
	}
	return check(C.rtlsdr_set_tuner_gain_mode(d.dev, C.int(m)))
}

func (d *rtlsdrDevice) SetTunerGain(tenthsDB int) error {
	return check(C.rtlsdr_set_tuner_gain(d.dev, C.int(tenthsDB)))
}

func (d *rtlsdrDevice) ResetBuffer() error { return check(C.rtlsdr_reset_buffer(d.dev)) }

func (d *rtlsdrDevice) ReadAsync(cb func([]byte)) error {
	h := cgo.NewHandle(cb)
	defer h.Delete()
	return check(C.rtlsdr_read_async_go(d.dev, C.uintptr_t(h)))
}

func (d *rtlsdrDevice) CancelAsync() error { return check(C.rtlsdr_cancel_async(d.dev)) }

func (d *rtlsdrDevice) Close() error { return check(C.rtlsdr_close(d.dev)) }

// callThroughTrampoline sends data through the same C trampoline and Go
// export librtlsdr uses, for tests (cgo is not allowed in _test.go files).
func callThroughTrampoline(data []byte, cb func([]byte)) {
	buf := C.CBytes(data)
	defer C.free(buf)
	h := cgo.NewHandle(cb)
	defer h.Delete()
	C.rtlsdr_trampoline_test((*C.uchar)(buf), C.uint32_t(len(data)), C.uintptr_t(h))
}

// bytesOf views a C buffer as a Go slice without copying; the callback
// copies before the buffer is reused.
func bytesOf(buf *C.uchar, n C.uint32_t) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(buf)), int(n))
}
