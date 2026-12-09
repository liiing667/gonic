package transcode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

type FFmpegTranscoder struct{}

var _ Transcoder = (*FFmpegTranscoder)(nil)

func NewFFmpegTranscoder() *FFmpegTranscoder {
	return &FFmpegTranscoder{}
}

var (
	ErrFFmpegKilled = fmt.Errorf("ffmpeg was killed early")
	ErrFFmpegExit   = fmt.Errorf("ffmpeg exited with non 0 status code")
)

func (*FFmpegTranscoder) Transcode(ctx context.Context, profile Profile, in string, out io.Writer) error {
	name, args, err := parseProfile(profile, in)
	if err != nil {
		return fmt.Errorf("split command: %w", err)
	}

	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // profile commands are hardcoded, args passed separately (no shell)
	cmd.Stdout = out
	cmd.WaitDelay = 500 * time.Millisecond

	var stderr cappedBuffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting cmd: %w", err)
	}

	if err := cmd.Wait(); err != nil {
		// A canceled context means the client or server stopped the stream.
		// Any other non-zero exit is an actual encoder failure, even when
		// ffmpeg uses its usual exit code of 1.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("waiting cmd: %w: %w", ctxErr, ErrFFmpegKilled)
		}

		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return fmt.Errorf("%w: %d: %s", ErrFFmpegExit, exitErr.ExitCode(), msg)
			}
			return fmt.Errorf("%w: %d", ErrFFmpegExit, exitErr.ExitCode())
		}
		return fmt.Errorf("waiting cmd: %w", err)
	}
	return nil
}

// cappedBuffer keeps encoder diagnostics small enough that a malicious or
// very chatty source can't grow the server's memory without bound.
type cappedBuffer struct {
	buf bytes.Buffer
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	originalLen := len(p)
	const maxStderr = 8 * 1024
	if b.buf.Len() < maxStderr {
		remaining := maxStderr - b.buf.Len()
		if len(p) > remaining {
			p = p[:remaining]
		}
		_, _ = b.buf.Write(p)
	}
	return originalLen, nil
}

func (b *cappedBuffer) String() string { return b.buf.String() }
