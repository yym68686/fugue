// The only disk here is the private S3 substitute's data disk.
// Recovery kernels attach it read-only and refuse all mutations.
package main

import (
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3bolt"
	bolt "go.etcd.io/bbolt"
)

func main() {
	if name, err := os.Hostname(); err != nil || name != "vault" || len(os.Args) != 2 {
		panic("run inside the vault fixture")
	}
	mode := os.Args[1]
	if mode != "archive" && mode != "missing" && mode != "cold" {
		panic("unexpected vault mode")
	}
	readonly := mode != "archive"
	db, err := bolt.Open("/archive/bucket.db", 0600, &bolt.Options{ReadOnly: readonly, Timeout: time.Second})
	if err != nil {
		panic(err)
	}
	defer db.Close()
	backend := s3bolt.New(db)
	if !readonly {
		if err := backend.CreateBucket("volume-a"); err != nil {
			panic(err)
		}
	}
	ok, err := backend.BucketExists("volume-a")
	if err != nil || !ok {
		panic("missing bucket")
	}
	api := gofakes3.New(backend).Server()
	srv := &http.Server{
		Addr: "10.77.4.2:9000", ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Println(r.Method)
			if readonly && r.Method != http.MethodGet && r.Method != http.MethodHead {
				http.Error(w, "read-only", http.StatusForbidden)
				return
			}
			if mode == "missing" && r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/data/") {
				fmt.Println("FAULT data unavailable")
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			api.ServeHTTP(w, r)
		}),
	}
	panic(srv.ListenAndServe())
}
