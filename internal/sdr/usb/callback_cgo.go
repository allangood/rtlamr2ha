//go:build cgo

package usb

// This file holds the //export, so its preamble may only declare: the C
// trampoline that calls it is defined in rtlsdr_cgo.go.

/*
#include <stdint.h>
*/
import "C"

import "runtime/cgo"

// goRtlsdrCallback receives each USB transfer from rtlsdr_read_async. It
// runs on the thread inside read_async and must return quickly.
//
//export goRtlsdrCallback
func goRtlsdrCallback(buf *C.uchar, n C.uint32_t, handle C.uintptr_t) {
	cb := cgo.Handle(handle).Value().(func([]byte))
	cb(bytesOf(buf, n))
}
