package data

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"

	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"

	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 验证码参数：答案取自去掉易混淆字符（I、L、O、0、1）的字母表，大小写不敏感（LoginState 按小写计算 HMAC）。
const (
	captchaAlphabet    = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	captchaLength      = 5
	captchaIDBytes     = 16
	captchaWidth       = 160
	captchaHeight      = 60
	captchaScale       = 3
	captchaSlot        = 30 // 每个字符占用的水平宽度（像素）
	captchaNoiseLines  = 6
	captchaNoiseDots   = 200
	captchaContentType = "image/png"
)

// captchaFace 是绘制字符的位图字体（7×13，基线距顶部 11 像素）。
var captchaFace = basicfont.Face7x13

// CaptchaFactory 实现 biz.CaptchaFactory：位图字体逐字绘制后最近邻放大、每字随机纵向偏移，叠加干扰线与噪点。
// 全部随机数取自 crypto/rand。可并发使用。
type CaptchaFactory struct{}

var _ biz.CaptchaFactory = (*CaptchaFactory)(nil)

// NewCaptchaFactory 创建验证码工厂。
func NewCaptchaFactory() *CaptchaFactory { return &CaptchaFactory{} }

// New 实现 biz.CaptchaFactory。
func (f *CaptchaFactory) New() (biz.Captcha, error) {
	answer := make([]byte, captchaLength)
	for i := range answer {
		answer[i] = captchaAlphabet[captchaIntn(len(captchaAlphabet))]
	}
	img := image.NewRGBA(image.Rect(0, 0, captchaWidth, captchaHeight))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{R: 245, G: 245, B: 240, A: 255}), image.Point{}, draw.Src)
	for range captchaNoiseLines {
		captchaLine(img, captchaPoint(), captchaPoint(), captchaColor(120, 200))
	}
	for i, ch := range answer {
		glyph := captchaGlyph(ch)
		x0 := (captchaWidth-captchaLength*captchaSlot)/2 + i*captchaSlot + captchaIntn(captchaSlot-7*captchaScale+1)
		y0 := captchaIntn(captchaHeight - 13*captchaScale + 1)
		ink := captchaColor(20, 110)
		for y := range glyph.Bounds().Dy() {
			for x := range glyph.Bounds().Dx() {
				if glyph.AlphaAt(x, y).A == 0 {
					continue
				}
				r := image.Rect(x0+x*captchaScale, y0+y*captchaScale, x0+(x+1)*captchaScale, y0+(y+1)*captchaScale)
				draw.Draw(img, r, image.NewUniform(ink), image.Point{}, draw.Src)
			}
		}
	}
	for range captchaNoiseDots {
		p := captchaPoint()
		img.Set(p.X, p.Y, captchaColor(60, 200))
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return biz.Captcha{}, fmt.Errorf("编码验证码图片: %w", err)
	}
	return biz.Captcha{
		ID: hex.EncodeToString(crypto.RandomBytes(captchaIDBytes)), Answer: string(answer),
		ContentType: captchaContentType, Image: buf.Bytes(),
	}, nil
}

// captchaGlyph 把一个字符绘制为 7×13 的透明度掩码。
func captchaGlyph(ch byte) *image.Alpha {
	m := captchaFace.Metrics()
	mask := image.NewAlpha(image.Rect(0, 0, captchaFace.Advance, captchaFace.Height))
	d := font.Drawer{Dst: mask, Src: image.Opaque, Face: captchaFace, Dot: fixed.Point26_6{Y: m.Ascent}}
	d.DrawString(string(ch))
	return mask
}

// captchaLine 用 Bresenham 算法画一条线段。
func captchaLine(img *image.RGBA, a, b image.Point, c color.RGBA) {
	dx, dy := captchaAbs(b.X-a.X), -captchaAbs(b.Y-a.Y)
	sx, sy := 1, 1
	if a.X > b.X {
		sx = -1
	}
	if a.Y > b.Y {
		sy = -1
	}
	e := dx + dy
	for {
		img.SetRGBA(a.X, a.Y, c)
		if a == b {
			return
		}
		if e2 := 2 * e; e2 >= dy {
			e += dy
			a.X += sx
		} else if e2 <= dx {
			e += dx
			a.Y += sy
		}
	}
}

func captchaAbs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// captchaPoint 返回图片内的随机点。
func captchaPoint() image.Point {
	return image.Point{X: captchaIntn(captchaWidth), Y: captchaIntn(captchaHeight)}
}

// captchaColor 返回各通道取值在 [lo, hi) 内的随机不透明颜色。
func captchaColor(lo, hi int) color.RGBA {
	ch := func() uint8 { return uint8(lo + captchaIntn(hi-lo)) } //nolint:gosec // 取值 < 256
	return color.RGBA{R: ch(), G: ch(), B: ch(), A: 255}
}

// captchaIntn 返回 [0, n) 内均匀分布的随机整数（crypto/rand，拒绝采样消除取模偏差）；n 必须为正且 < 2^31。
func captchaIntn(n int) int {
	limit := uint32(1<<32 - (1<<32)%uint64(n)) //nolint:gosec // n < 2^31，结果在 uint32 范围内
	var b [4]byte
	for {
		_, _ = rand.Read(b[:]) // Go 1.24 起 crypto/rand.Read 不会返回错误
		if v := binary.BigEndian.Uint32(b[:]); limit == 0 || v < limit {
			return int(v % uint32(n)) //nolint:gosec // n 为正
		}
	}
}
