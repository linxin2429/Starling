package cronexpr

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	_ "embed" // 嵌入构建期固定的时区数据，不依赖运行节点时区。
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// Version 是当前构建可选的 IANA 时区数据版本。非 UTC 定义须显式保存该值。
const Version = "2026c"

// 来自 Go 1.27.5 的 lib/time/zoneinfo.zip，数据来源和公有领域声明见同目录 README。
// 用 gzip -n -9 -c "$(go env GOROOT)/lib/time/zoneinfo.zip" | base64 重现文本文件。
// 引入新版本时先保留旧清单，待现存计划和待发记录不再引用旧版本后移除旧清单。
//
//go:embed tzdb/2026c.gz.b64
var encodedZones string

const zoneDigest = "b2d18a7c8fa8142097a48c99609fb3c92db5ee98bc740294e57eab8ae9f94779"

// Catalog 为只读时区清单。健全性与摘要在启动时校验，运行时只按名称查表。
type Catalog struct {
	zones map[string]*time.Location
}

var packaged = sync.OnceValues(func() (*Catalog, error) {
	return loadZones(encodedZones)
})

// DefaultCatalog 返回随构建发布的时区清单。校验失败时不得回退到主机时区。
func DefaultCatalog() (*Catalog, error) { return packaged() }

// ErrZone 表示缺少精确匹配的时区名或时区数据版本。
var ErrZone = errors.New("cronexpr: 时区或时区版本未登记")

// Location 按时区名和版本取得随构建发布的固定时区。
func Location(name, version string) (*time.Location, error) {
	c, err := DefaultCatalog()
	if err != nil {
		return nil, err
	}
	return c.Location(name, version)
}

// Location 返回已加载的指定版本。UTC 仅接受空版本或 UTC，所有其他名称均区分大小写。
func (c *Catalog) Location(name, version string) (*time.Location, error) {
	if name == "UTC" && (version == "" || version == "UTC") {
		return time.UTC, nil
	}
	if version == Version && len(name) <= 64 {
		if loc := c.zones[name]; loc != nil {
			return loc, nil
		}
	}
	return nil, ErrZone
}

func loadZones(data string) (*Catalog, error) {
	gz, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(data)))
	if err != nil {
		return nil, fmt.Errorf("cronexpr: 时区包格式: %w", err)
	}
	archive, readErr := io.ReadAll(io.LimitReader(gz, 1<<20))
	if err := errors.Join(readErr, gz.Close()); err != nil {
		return nil, fmt.Errorf("cronexpr: 读取时区包: %w", err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(archive)) != zoneDigest {
		return nil, errors.New("cronexpr: 时区包摘要错误")
	}
	r, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, fmt.Errorf("cronexpr: 时区清单格式: %w", err)
	}
	c := &Catalog{zones: make(map[string]*time.Location, len(r.File))}
	for _, f := range r.File {
		// 仅登记地理区域和地区别名，不开放缩写、裸偏移、Etc 下的固定偏移。
		region, _, ok := strings.Cut(f.Name, "/")
		if !ok || region == "Etc" || len(f.Name) > 64 {
			continue
		}
		loc, err := loadLocation(f)
		if err != nil {
			return nil, fmt.Errorf("cronexpr: 加载时区 %s: %w", f.Name, err)
		}
		c.zones[f.Name] = loc
	}
	return c, nil
}

func loadLocation(f *zip.File) (*time.Location, error) {
	file, err := f.Open()
	if err != nil {
		return nil, err
	}
	b, readErr := io.ReadAll(io.LimitReader(file, 1<<16))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	return time.LoadLocationFromTZData(f.Name, b)
}
