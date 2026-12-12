// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package blockio reads and writes a block device with O_DIRECT, past the
// page cache, so two mappings of one image on one host see each other's
// writes. Tests use it as a hypervisor would use a staged device.
package blockio

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// Align is the alignment of offsets and lengths.
const Align = 4096

// Device is an open block device.
type Device struct {
	f *os.File
}

// Open opens path for reading and writing, or for reading only, with
// O_DIRECT; a file system without O_DIRECT (tmpfs) gets a plain open.
func Open(path string, readOnly bool) (*Device, error) {
	flag := os.O_RDWR
	if readOnly {
		flag = os.O_RDONLY
	}
	f, err := os.OpenFile(path, flag|syscall.O_DIRECT, 0)
	if errors.Is(err, syscall.EINVAL) {
		f, err = os.OpenFile(path, flag, 0)
	}
	if err != nil {
		return nil, err
	}
	return &Device{f: f}, nil
}

// buffer is an Align-aligned buffer of n bytes; free it with unix.Munmap.
func buffer(n int) ([]byte, error) {
	return unix.Mmap(-1, 0, n, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
}

func check(n int, off int64) error {
	if n%Align != 0 || off%Align != 0 || n == 0 {
		return fmt.Errorf("blockio: length %d and offset %d must be multiples of %d", n, off, Align)
	}
	return nil
}

// ReadAt reads len(p) bytes at off.
func (d *Device) ReadAt(p []byte, off int64) (int, error) {
	if err := check(len(p), off); err != nil {
		return 0, err
	}
	buf, err := buffer(len(p))
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Munmap(buf) }()
	n, err := d.f.ReadAt(buf, off)
	copy(p, buf[:n])
	return n, err
}

// WriteAt writes p at off.
func (d *Device) WriteAt(p []byte, off int64) (int, error) {
	if err := check(len(p), off); err != nil {
		return 0, err
	}
	buf, err := buffer(len(p))
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Munmap(buf) }()
	copy(buf, p)
	return d.f.WriteAt(buf, off)
}

// Flush syncs the device.
func (d *Device) Flush() error { return d.f.Sync() }

// Close closes the device.
func (d *Device) Close() error { return d.f.Close() }
