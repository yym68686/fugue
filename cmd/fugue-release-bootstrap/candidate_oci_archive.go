package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"fugue/internal/releaseguardian"
)

func verifyCandidateOCIArchive(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 5 && len(args) != 6 {
		return errors.New(usage)
	}
	var platform string
	if len(args) == 6 {
		platform = args[5]
	}
	var input io.Reader = os.Stdin
	if args[0] != "-" {
		if !filepath.IsAbs(args[0]) {
			return errors.New("candidate archive requires an absolute path or standard input")
		}
		file, err := os.OpenFile(args[0], os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			return errors.New("candidate archive could not be opened")
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("candidate archive must be a regular file or streamed on stdin")
		}
		input = file
	}
	report, err := releaseguardian.VerifyCandidateOCIArchive(ctx, input, releaseguardian.CandidateOCIArchive{
		SourceRevision: args[1],
		ArchiveDigest:  args[2],
		ManifestDigest: args[3],
		ConfigDigest:   args[4],
		Platform:       platform,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}
