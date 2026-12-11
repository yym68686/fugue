package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func (c *CLI) newSourceUploadCommand() *cobra.Command {
	return newGroupCmd("source-upload",
		"Inspect uploaded source archives and their import references", nil, c.newSourceUploadShowCommand(),
		c.newSourceUploadStatusCommand(),
		c.newSourceUploadResumeCommand(),
		c.newSourceUploadDownloadCommand())
}

func (c *CLI) newSourceUploadShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <upload-id>", "Show uploaded source metadata and referencing operations", []string{"get", "status"}, cobra.ExactArgs(1), false, (*Client).GetSourceUpload, "source_upload", renderSourceUploadInspection)
}

func (c *CLI) newSourceUploadDownloadCommand() *cobra.Command {
	opts := struct {
		Output        string
		DownloadToken string
	}{}
	cmd := &cobra.Command{
		Use:   "download <upload-id>",
		Short: "Download an uploaded source archive by download token",
		Long: strings.TrimSpace(`
Download the immutable source archive behind a source upload.

The archive endpoint is protected by the per-upload download token. Metadata
inspection still uses the current API key, but the archive bytes require
--download-token so the CLI does not bypass the control-plane sharing model.
`),
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.DownloadToken) == "" {
				return fmt.Errorf("--download-token is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			upload, archiveBytes, err := client.DownloadSourceUploadArchive(args[0], opts.DownloadToken)
			if err != nil {
				return err
			}
			outputPath := strings.TrimSpace(opts.Output)
			if outputPath == "" {
				outputPath = strings.TrimSpace(upload.Filename)
			}
			if outputPath == "" {
				outputPath = strings.TrimSpace(args[0]) + ".tgz"
			}
			if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil && filepath.Dir(outputPath) != "." {
				return fmt.Errorf("create output directory: %w", err)
			}
			if err := os.WriteFile(outputPath, archiveBytes, 0o600); err != nil {
				return fmt.Errorf("write archive %s: %w", outputPath, err)
			}
			return c.renderJSONOr(map[string]any{"source_upload": upload, "archive": outputPath, "bytes": len(archiveBytes)}, func() error {
				return writeKVs(c.stdout, "upload_id", strings.TrimSpace(upload.ID), "archive", outputPath, "bytes", fmt.Sprintf("%d", len(archiveBytes)), "archive_sha256", strings.TrimSpace(upload.SHA256))
			})
		},
	}
	cmd.Flags().StringVarP(&opts.Output, "output", "o", "", "Output archive path. Defaults to the uploaded filename")
	cmd.Flags().StringVar(&opts.DownloadToken, "download-token", "", "Per-upload archive download token")
	return cmd
}

func renderSourceUploadInspection(w io.Writer, inspection model.SourceUploadInspection) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("upload_id", strings.TrimSpace(inspection.Upload.ID), "tenant_id", strings.TrimSpace(inspection.Upload.TenantID), "filename", strings.TrimSpace(inspection.Upload.Filename), "content_type", strings.TrimSpace(inspection.Upload.ContentType), "archive_sha256", strings.TrimSpace(inspection.Upload.SHA256), "archive_size_bytes", fmt.Sprintf("%d", inspection.Upload.SizeBytes), "created_at", formatTime(inspection.Upload.CreatedAt), "updated_at", formatTime(inspection.Upload.UpdatedAt))
		if len(inspection.References) == 0 {
			return
		}
		out.Println()
		out.Do(writeSourceUploadReferenceTable(out, inspection.References))
	})
}

func writeSourceUploadReferenceTable(w io.Writer, references []model.SourceUploadReference) error {
	sorted := append([]model.SourceUploadReference(nil), references...)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].CreatedAt.Equal(sorted[j].CreatedAt) {
			return sorted[i].CreatedAt.After(sorted[j].CreatedAt)
		}
		return strings.TrimSpace(sorted[i].OperationID) < strings.TrimSpace(sorted[j].OperationID)
	})
	return writeTabTable(w,
		"OPERATION\tTYPE\tSTATUS\tAPP\tBUILD\tSOURCE_DIR\tIMAGE\tUPDATED", func(tw *errWriter) {
			for _, reference := range sorted {
				appName := firstNonEmptyTrimmed(strings.TrimSpace(reference.AppName), strings.TrimSpace(reference.AppID))
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					strings.TrimSpace(reference.OperationID),
					strings.TrimSpace(reference.OperationType),
					strings.TrimSpace(reference.OperationStatus),
					appName,
					strings.TrimSpace(reference.BuildStrategy),
					strings.TrimSpace(reference.SourceDir),
					strings.TrimSpace(reference.ResolvedImageRef),
					formatTime(reference.UpdatedAt))
			}
		})
}
