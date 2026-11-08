package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// span 是覆盖率文件中的一个语句块（行号闭区间）。
type span struct {
	start, end int
}

// profiles 以仓库相对路径为键，记录每个语句块是否被执行过（多份文件合并时取「或」）。
type profiles map[string]map[span]bool

// blockRE 匹配覆盖率文件的一行：file:startLine.startCol,endLine.endCol numStmts count。
var blockRE = regexp.MustCompile(`^(.+):(\d+)\.\d+,(\d+)\.\d+ (\d+) (\d+)$`)

// loadProfiles 读取 dirs 中各目录下全部 *.out 覆盖率文件；不存在的目录视为空目录。
func loadProfiles(dirs []string, moduleRoot string) (profiles, error) {
	var files []string
	for _, dir := range dirs {
		matched, err := filepath.Glob(filepath.Join(dir, "*.out"))
		if err != nil {
			return nil, fmt.Errorf("查找覆盖率文件: %w", err)
		}
		files = append(files, matched...)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("%s 下未找到覆盖率文件，请先执行 make test", strings.Join(dirs, "、"))
	}
	prefix := strings.TrimSuffix(moduleRoot, "/") + "/"
	prof := profiles{}
	for _, f := range files {
		if err := prof.load(f, prefix); err != nil {
			return nil, err
		}
	}
	return prof, nil
}

func (p profiles) load(name, prefix string) error {
	fh, err := os.Open(filepath.Clean(name))
	if err != nil {
		return fmt.Errorf("打开 %s: %w", name, err)
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "mode:") {
			continue
		}
		if err := p.addLine(line, prefix); err != nil {
			return fmt.Errorf("%s:%d: %w", name, lineNo, err)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("读取 %s: %w", name, err)
	}
	return nil
}

var errMalformed = errors.New("覆盖率记录格式错误")

func (p profiles) addLine(line, prefix string) error {
	m := blockRE.FindStringSubmatch(line)
	if m == nil {
		return fmt.Errorf("%w：%q", errMalformed, line)
	}
	// 正则已保证以下字段为十进制数字，只需处理溢出
	start, err1 := strconv.Atoi(m[2])
	end, err2 := strconv.Atoi(m[3])
	count, err3 := strconv.ParseInt(m[5], 10, 64)
	if err := errors.Join(err1, err2, err3); err != nil {
		return fmt.Errorf("%w：%q: %w", errMalformed, line, err)
	}
	file, ok := strings.CutPrefix(m[1], prefix)
	if !ok {
		// 不属于本仓库模块的文件（理论上不会出现）直接忽略
		return nil
	}
	blocks, ok := p[file]
	if !ok {
		blocks = map[span]bool{}
		p[file] = blocks
	}
	s := span{start: start, end: end}
	blocks[s] = blocks[s] || count > 0
	return nil
}

// lineState 是一行代码的覆盖状态。
type lineState uint8

const (
	// stateNone 表示该行不属于任何语句块，不计入统计。
	stateNone lineState = iota
	// stateMissed 表示该行只属于未执行的语句块。
	stateMissed
	// stateCovered 表示该行属于至少一个已执行的语句块。
	stateCovered
)

// lineStates 计算 file 中指定行的覆盖状态；file 不在覆盖率数据中时 ok 为 false。
func (p profiles) lineStates(file string, lines lineSet) (states map[int]lineState, ok bool) {
	blocks, ok := p[file]
	if !ok {
		return nil, false
	}
	states = make(map[int]lineState, len(lines))
	for s, covered := range blocks {
		for l := s.start; l <= s.end; l++ {
			if _, changed := lines[l]; !changed {
				continue
			}
			switch {
			case covered:
				states[l] = stateCovered
			case states[l] == stateNone:
				states[l] = stateMissed
			}
		}
	}
	return states, true
}
