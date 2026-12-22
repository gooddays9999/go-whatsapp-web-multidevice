package usecase

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestVideoThumbnailFrame(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("requires ffmpeg")
	}
	for _, duration := range []string{"0.4", "1", "3"} {
		t.Run(duration, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "qa.mp4")
			// Red first frame, blue after half a second.
			out, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i",
				"color=red:s=96x64:r=10:d="+duration, "-vf", "drawbox=color=blue:t=fill:enable='gte(t,0.5)'",
				"-c:v", "mpeg4", file).CombinedOutput()
			if err != nil {
				t.Fatalf("fixture: %v %s", err, out)
			}
			for _, firstOnly := range []bool{false, true} {
				frame, err := videoThumbnailFrame(t.Context(), file, firstOnly)
				if err != nil {
					t.Fatal(err)
				}
				r, _, b, _ := frame.At(10, 10).RGBA()
				if frame.Bounds().Dx() != 100 || (r > b) != (firstOnly || duration != "3") {
					t.Fatalf("firstOnly=%t size=%v red=%d blue=%d", firstOnly, frame.Bounds(), r, b)
				}
			}
		})
	}
	if _, err := videoThumbnailFrame(t.Context(), filepath.Join(t.TempDir(), "absent.mp4"), false); err == nil {
		t.Fatal("missing input should fail")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := videoThumbnailFrame(ctx, "unused", false); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
