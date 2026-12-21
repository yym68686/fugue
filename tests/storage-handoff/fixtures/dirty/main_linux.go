// A synthetic NFS client that holds a dirty mapping across a partition.
package main

import (
	"bytes"
	"os"
	"syscall"
	"time"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	name, err := os.Hostname()
	check(err)
	if name != "node1" {
		panic("client fixture only")
	}
	f, err := os.OpenFile("/data/page", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	check(err)
	defer f.Close()
	initial := bytes.Repeat([]byte("o"), 4096)
	_, err = f.Write(initial)
	check(err)
	check(f.Sync())
	page, err := syscall.Mmap(int(f.Fd()), 0, 4096, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	check(err)
	defer syscall.Munmap(page)
	if !bytes.Equal(page, initial) {
		panic("mapping does not reflect the old service")
	}
	check(os.WriteFile("/state/mapped", []byte("yes"), 0600))
	for {
		if _, err = os.Stat("/state/dirty"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	page[0] = 'x'
	if page[0] != 'x' {
		panic("no local dirty page")
	}
	check(os.WriteFile("/state/cached", page[:1], 0600))
	// A hard NFS mount may block inside sync. Only the new server's
	// filesystem can tell us if the old writer made progress.
	if f.Sync() == nil {
		check(os.WriteFile("/state/page-synced", []byte("yes"), 0600))
	}
}
