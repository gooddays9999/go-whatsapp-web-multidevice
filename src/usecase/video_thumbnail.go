package usecase

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/png"
	"os/exec"
)

// FFmpeg can exit successfully without producing a frame when seeking past
// the last frame. Fall back to the first frame before attempting any upload.
func videoThumbnailFrame(ctx context.Context, input string, firstOnly bool) (image.Image, error) {
	for _, offset := range []string{"1", "0"} {
		if firstOnly && offset == "1" {
			continue
		}
		cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-loglevel", "error",
			"-i", input, "-ss", offset, "-frames:v", "1", "-vf", "scale=100:-1",
			"-c:v", "png", "-f", "image2pipe", "pipe:1")
		data, err := cmd.Output()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, err
		}
		if len(data) != 0 {
			return png.Decode(bytes.NewReader(data))
		}
	}
	return nil, errors.New("no decodable video frame")
}
