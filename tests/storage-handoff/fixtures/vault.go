// The isolated, disposable S3 test double lives in a separate Linux guest.
// It has one private link and no block devices or ambient credentials.
package main

import (
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

func main() {
	if name, err := os.Hostname(); err != nil || name != "vault" {
		panic("run inside the vault fixture")
	}
	backend := s3mem.New()
	if err := backend.CreateBucket("volume-a"); err != nil {
		panic(err)
	}
	api := gofakes3.New(backend).Server()
	srv := &http.Server{
		Addr: "10.77.4.2:9000", ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut || r.Method == http.MethodGet {
				fmt.Printf("%s %d\n", r.Method, r.ContentLength)
			}
			api.ServeHTTP(w, r)
		}),
	}
	panic(srv.ListenAndServe())
}
