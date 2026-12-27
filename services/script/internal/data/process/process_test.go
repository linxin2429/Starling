package process

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestResourceAccounting(t *testing.T) {
	require.Error(t, LimitData(10))
	cpu, err := CPU(os.Getpid())
	require.NoError(t, err)
	require.Positive(t, cpu)
	cpu2, err := CPU(0)
	require.NoError(t, err)
	require.GreaterOrEqual(t, cpu2, cpu)
	_, err = CPU(1 << 25)
	require.Error(t, err)
	size, err := DataSize(os.Getpid())
	require.NoError(t, err)
	require.Positive(t, size)
	_, err = DataSize(-1)
	require.Error(t, err)
	for _, invalid := range []string{"", "VmData: -1 kB", "VmData: abc kB", "VmData: 4 KB"} {
		_, err = parseSize([]byte(invalid))
		require.Error(t, err)
	}
}

func TestPollableInput(t *testing.T) {
	var fds [2]int
	require.NoError(t, unix.Pipe2(fds[:], unix.O_CLOEXEC))
	in, err := PollableInput(fds[0])
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, in.Close()) })
	_, err = unix.Write(fds[1], []byte("frame"))
	require.NoError(t, err)
	require.NoError(t, unix.Close(fds[1]))
	got, err := io.ReadAll(in)
	require.NoError(t, err)
	require.Equal(t, "frame", string(got))

	// 普通文件不能注册到轮询器，必须在启动时报错，不能留到读取时得到 EAGAIN。
	file, err := os.Create(filepath.Join(t.TempDir(), "input"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	fd, err := unix.Dup(int(file.Fd()))
	require.NoError(t, err)
	_, err = PollableInput(fd)
	require.ErrorContains(t, err, "轮询器")
	_, err = PollableInput(-1)
	require.ErrorContains(t, err, "非阻塞")
}
