package httptransport

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// chunkFilePath returns the path of the file holding chunk i of a transfer.
// Chunk 0 is written directly to the output file.
func chunkFilePath(outputFile string, i int) string {
	if i == 0 {
		return outputFile
	}
	return outputFile + "-" + fmt.Sprint(i)
}

// controlFilePath returns the path of the control file for a transfer.
func controlFilePath(outputFile string) string {
	return outputFile + "-control"
}

// RemoveTransferFiles removes the output file and all temporary files created
// by the HTTP transport for a transfer (chunk files and the control file).
// It is safe to call for transfers that were never chunked or never started.
func RemoveTransferFiles(outputFile string) {
	if outputFile == "" {
		return
	}

	_ = os.Remove(outputFile)
	_ = os.Remove(controlFilePath(outputFile))

	matches, err := filepath.Glob(outputFile + "-*")
	if err != nil {
		return
	}
	for _, match := range matches {
		suffix := strings.TrimPrefix(match, outputFile+"-")
		if suffix == "control" || isChunkNumber(suffix) {
			_ = os.Remove(match)
		}
	}
}

func isChunkNumber(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
