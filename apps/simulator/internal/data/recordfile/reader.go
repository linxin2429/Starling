package recordfile

import (
	"bufio"
	"compress/gzip"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Reader 聚合全部分片。运行中的只读校验只访问运行清单和连接记录。
type Reader struct {
	root *os.Root
	Runs []ledger.Run
}

// Open 首先完整检查所有分片身份和时间线。live 只用于在线与离线状态核对。
func Open(path string, live bool) (*Reader, error) {
	root, err := os.OpenRoot(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	r := &Reader{root: root}
	if err := r.load(live); err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return r, nil
}

func (r *Reader) load(live bool) error {
	entries, err := os.ReadDir(r.root.Name())
	if err != nil {
		return err
	}
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "shard-") && e.IsDir() {
			n++
		}
	}
	if n == 0 {
		return errors.New("没有分片记录")
	}
	r.Runs = make([]ledger.Run, n)
	for i := range n {
		p := &r.Runs[i]
		if err := readJSON(r.root, fmt.Sprintf("shard-%d/run.json", i), p); err != nil {
			return err
		}
		if p.Shard != (scenario.Shard{Index: i, Count: n}).String() || !sameRun(&r.Runs[0], p) {
			return fmt.Errorf("分片 %d 的编号、运行 ID、场景摘要或时间线不一致", i)
		}
		if !live && p.Valid == nil {
			return fmt.Errorf("分片 %d 运行未结束或异常退出", i)
		}
	}
	return nil
}

func sameRun(a, b *ledger.Run) bool {
	return scenario.ValidName(a.ID) && a.ID == b.ID && a.Scenario == b.Scenario &&
		a.Digest != "" && a.Digest == b.Digest &&
		a.StartMS == b.StartMS && a.EndMS == b.EndMS && a.EndMS > a.StartMS && len(a.Phases) != 0 &&
		slices.Equal(a.Phases, b.Phases)
}

// Close 关闭记录目录。
func (r *Reader) Close() error { return r.root.Close() }

func readJSON(root *os.Root, name string, dst any) error {
	f, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(json.UnmarshalRead(io.LimitReader(f, 128<<20), dst), f.Close())
}

func readAll[T any](r *Reader, name string) ([]T, error) {
	var rows []T
	for i := range r.Runs {
		file := fmt.Sprintf("shard-%d/%s.jsonl", i, name)
		err := readFile(r.root, file, &rows)
		if err != nil {
			return nil, fmt.Errorf("读取 %s: %w", file, err)
		}
	}
	return rows, nil
}

func readFile[T any](root *os.Root, name string, rows *[]T) error {
	if name == "" {
		return errors.New("记录名为空")
	}
	if strings.HasSuffix(name, "/connections.jsonl") {
		f, err := root.Open(name)
		if err == nil {
			return errors.Join(scan(f, true, rows), f.Close())
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	f, err := root.Open(name + ".gz")
	if err != nil {
		return err
	}
	z, err := gzip.NewReader(f)
	if err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(scan(z, false, rows), z.Close(), f.Close())
}

func scan[T any](src io.Reader, live bool, rows *[]T) error {
	reader := bufio.NewReaderSize(src, 128<<10)
	for {
		row, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			if !live && len(row) > 0 {
				return io.ErrUnexpectedEOF
			}
			return nil
		}
		if err != nil {
			return err
		}
		var x T
		if err := json.Unmarshal(row, &x); err != nil {
			return err
		}
		*rows = append(*rows, x)
	}
}

// Connections 每次重开连接事件文件，允许运行中只看已完整刷出的行。
func (r *Reader) Connections() ([]ledger.Connection, error) {
	return readAll[ledger.Connection](r, "connections")
}

// Uplinks 读取各设备的分钟计数。
func (r *Reader) Uplinks() ([]ledger.Uplink, error) { return readAll[ledger.Uplink](r, "uplink") }

// Samples 读取已抽样的上行标识。
func (r *Reader) Samples() ([]ledger.Sample, error) { return readAll[ledger.Sample](r, "samples") }

// Downlinks 读取各设备的指令统计。
func (r *Reader) Downlinks() ([]ledger.Downlink, error) {
	return readAll[ledger.Downlink](r, "downlinks")
}

// Report 核对各分片的结果与运行标识，写入合并报告。运行中的核对结论也会保留。
func (r *Reader) Report() (ledger.Report, error) {
	parts := make([]ledger.Report, len(r.Runs))
	for i := range parts {
		p, run := &parts[i], &r.Runs[i]
		if err := readJSON(r.root, fmt.Sprintf("shard-%d/report.json", i), p); err != nil {
			return ledger.Report{}, err
		}
		if run.Valid == nil || p.ID != run.ID || p.Digest != run.Digest ||
			p.Valid != *run.Valid || p.Devices != run.Devices {
			return ledger.Report{}, errors.New("分片报告与运行清单不一致")
		}
	}
	report := ledger.Merge(parts)
	err := r.locked(func() error {
		if err := r.loadConclusions(&report); err != nil {
			return err
		}
		return writeJSON(r.root, "report.json", &report)
	})
	return report, err
}

type conclusion struct {
	ExitCode *int `json:"exit_code"`
}

func (r *Reader) loadConclusions(report *ledger.Report) error {
	report.Verify = map[string]int{}
	for _, kind := range []string{"uplink", "presence", "offline", "downlink", "latest"} {
		var v conclusion
		err := readJSON(r.root, "verify-"+kind+".json", &v)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if v.ExitCode != nil {
			report.Verify[kind] = *v.ExitCode
		}
	}
	return nil
}

// SaveVerification 原子写出核对结论，并在已有合并报告时更新其中的退出码。
func (r *Reader) SaveVerification(kind string, v any) error {
	if !scenario.ValidName(kind) {
		return errors.New("非法核对名称")
	}
	return r.locked(func() error {
		if err := writeJSON(r.root, "verify-"+kind+".json", v); err != nil {
			return err
		}
		var report ledger.Report
		err := readJSON(r.root, "report.json", &report)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := r.loadConclusions(&report); err != nil {
			return err
		}
		return writeJSON(r.root, "report.json", &report)
	})
}

func (r *Reader) locked(work func() error) error {
	f, err := r.root.Open(".")
	if err != nil {
		return err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(work(), f.Close())
}
