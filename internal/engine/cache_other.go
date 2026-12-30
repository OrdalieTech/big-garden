//go:build !linux

package engine

import (
	"io"
	"os"
)

const dropWindowBytes = 64 << 20

func dropCopyWindow(*os.File, int64) {}

type writeDropper struct{}

func newWriteDropper(*os.File) writeDropper          { return writeDropper{} }
func (*writeDropper) advance(int64)                  {}
func (*writeDropper) finish(int64)                   {}
func pacedPages(_ *os.File, src io.Reader) io.Reader { return src }

func copyHints(*os.File) func(int64) { return nil }
