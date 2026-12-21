package usecase

import (
	"context"
	"image"
	"image/color"
	"image/gif"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestCommunityGIF(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	dir := t.TempDir()
	a := image.NewPaletted(image.Rect(0, 0, 31, 31), color.Palette{color.Black, color.White})
	b := image.NewPaletted(a.Rect, a.Palette)
	b.SetColorIndex(1, 1, 1)
	f, err := os.Create(filepath.Join(dir, "in.gif"))
	if err != nil {
		t.Fatal(err)
	}
	if err = gif.EncodeAll(f, &gif.GIF{Image: []*image.Paletted{a, b}, Delay: []int{10, 10}}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	out := filepath.Join(dir, "out.mp4")
	if err = convertCommunityGIF(context.Background(), f.Name(), out); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(out)
	if err != nil || http.DetectContentType(data) != "video/mp4" {
		t.Fatal("bad video", err)
	}
}
