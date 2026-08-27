package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	storage "github.com/apadewar/nimbus/storage"
)

func main() {
	mode := flag.String("mode", "write", "demo mode: write or recover")
	dir := flag.String("dir", ".nimbus-crash-demo", "directory used for the WAL")
	interval := flag.Duration("interval", 10*time.Millisecond, "delay between writes in write mode")
	flag.Parse()

	switch *mode {
	case "write":
		if err := writeMode(*dir, *interval); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "recover":
		if err := recoverMode(*dir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q; use write or recover\n", *mode)
		os.Exit(2)
	}
}

func writeMode(dir string, interval time.Duration) error {
	store, err := storage.Open(dir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer store.Close()

	sequence := store.Seq()
	if sequence == 0 {
		if err := store.Put([]byte("demo/ready"), []byte("process started")); err != nil {
			return fmt.Errorf("write readiness record: %w", err)
		}
	}
	fmt.Printf("READY pid=%d dir=%s seq=%d\n", os.Getpid(), dir, store.Seq())
	fmt.Println("Terminate this process abruptly, then run with -mode recover.")

	counter := store.Seq()
	for {
		counter++
		key := fmt.Sprintf("demo/record/%012d", counter)
		value := fmt.Sprintf("value-%012d", counter)
		if err := store.Put([]byte(key), []byte(value)); err != nil {
			return fmt.Errorf("write record %d: %w", counter, err)
		}
		time.Sleep(interval)
	}
}

func recoverMode(dir string) error {
	store, err := storage.Open(dir)
	if err != nil {
		return fmt.Errorf("open recovered store: %w", err)
	}
	defer store.Close()

	iterator, err := store.RangeScan(nil, nil)
	if err != nil {
		return fmt.Errorf("scan recovered store: %w", err)
	}
	defer iterator.Close()

	var records int
	for iterator.Next() {
		records++
	}
	fmt.Printf("RECOVERED dir=%s seq=%d records=%d\n", dir, store.Seq(), records)
	return nil
}
