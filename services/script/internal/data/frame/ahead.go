package frame

import "github.com/linxin2429/Starling/services/script/internal/biz"

// 提前送入管道的输入上限。子进程按 MaxAhead 预留队列，它的读循环因此不会停在队列上，
// 始终能发现父进程关闭管道；总大小的上限使这些输入只占脚本内存额度的很小一部分。
const (
	MaxAhead      = 16
	maxAheadBytes = 64 << 10
)

// Ahead 返回 inputs 中可以一次提前送入管道的前若干条。
func Ahead(inputs []biz.Input) []biz.Input {
	size := 0
	for i, in := range inputs {
		size += headerSize + runSize + len(in.Topic) + len(in.Data)
		if i == MaxAhead || size > maxAheadBytes {
			return inputs[:i]
		}
	}
	return inputs
}
