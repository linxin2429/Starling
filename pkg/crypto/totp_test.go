package crypto

import (
	"encoding/base32"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 两份 RFC 公开向量共用的 ASCII 测试输入。
const otpVectorKey = "12345678901234567890"

func TestGenerateTOTPSecret(t *testing.T) {
	t.Parallel()
	secret, encoded := GenerateTOTPSecret()
	require.Len(t, secret, 20)
	require.Regexp(t, "^[A-Z2-7]{32}$", encoded)
	decoded, err := base32.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	assert.Equal(t, secret, decoded)
	other, _ := GenerateTOTPSecret()
	assert.NotEqual(t, secret, other)
}

// TestHOTPRFC4226 检查附录 D 表 2 的截断中间值和全部 10 个六位验证码。
func TestHOTPRFC4226(t *testing.T) {
	t.Parallel()
	for counter, tt := range []struct {
		truncated uint32
		code      string
	}{
		{1284755224, "755224"},
		{1094287082, "287082"},
		{137359152, "359152"},
		{1726969429, "969429"},
		{1640338314, "338314"},
		{868254676, "254676"},
		{1918287922, "287922"},
		{82162583, "162583"},
		{673399871, "399871"},
		{645520489, "520489"},
	} {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			key := []byte(otpVectorKey)
			assert.Equal(t, tt.truncated, hotpValue(key, uint64(counter)))
			step, ok := VerifyTOTP(key, tt.code, time.Unix(int64(counter)*30, 0), -1)
			require.True(t, ok)
			assert.Equal(t, int64(counter), step)
		})
	}
}

// TestTOTPRFC6238 检查附录 B 全部 SHA-1 八位向量及平台使用的低六位，含前导零和 2038 年之后的时间。
func TestTOTPRFC6238(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		unix, step int64
		code       string
	}{
		{59, 0x1, "94287082"},
		{1111111109, 0x23523ec, "07081804"},
		{1111111111, 0x23523ed, "14050471"},
		{1234567890, 0x273ef07, "89005924"},
		{2000000000, 0x3f940aa, "69279037"},
		{20000000000, 0x27bc86aa, "65353130"},
	} {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			key := []byte(otpVectorKey)
			value := hotpValue(key, uint64(tt.step))
			assert.Equal(t, tt.code, fmt.Sprintf("%08d", value%100_000_000))
			now := time.Unix(tt.unix, 0)
			step, ok := VerifyTOTP(key, tt.code[2:], now, tt.step-1)
			require.True(t, ok)
			assert.Equal(t, tt.step, step)
			_, ok = VerifyTOTP(key, tt.code, now, -1)
			assert.False(t, ok, "平台只接受六位码")
			_, ok = VerifyTOTP(key, tt.code[2:], now, step)
			assert.False(t, ok, "已使用的时间步不能再次推进")
		})
	}
}

func TestVerifyTOTPWindow(t *testing.T) {
	t.Parallel()
	// 时间步 2 的有效窗口为 [30, 120) 秒，命中值须始终为 2。
	for _, tt := range []struct {
		name string
		now  time.Time
		last int64
		want bool
	}{
		{"提前两步", time.Unix(29, 999_999_999), -1, false},
		{"提前一步", time.Unix(30, 0), 1, true},
		{"当前步", time.Unix(60, 0), 1, true},
		{"延迟一步", time.Unix(119, 999_999_999), 1, true},
		{"延迟两步", time.Unix(120, 0), -1, false},
		{"已经使用", time.Unix(90, 0), 2, false},
		{"时钟回拨", time.Unix(90, 0), 3, false},
		{"非法上次时间步", time.Unix(60, 0), -2, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			step, ok := VerifyTOTP([]byte(otpVectorKey), "359152", tt.now, tt.last)
			require.Equal(t, tt.want, ok)
			if ok {
				assert.Equal(t, int64(2), step)
			} else {
				assert.Zero(t, step)
			}
		})
	}
}

func TestVerifyTOTPInvalid(t *testing.T) {
	t.Parallel()
	key := []byte(otpVectorKey)
	// 给出可用相应错误密钥计算出的码，确保在密钥校验阶段拒绝。
	codeFor := func(secret []byte) string {
		return fmt.Sprintf("%06d", hotpValue(secret, 0)%1_000_000)
	}
	zeros := make([]byte, 20)
	for _, tt := range []struct {
		name   string
		secret []byte
		code   string
		unix   int64
	}{
		{"缺少密钥", nil, codeFor(nil), 0},
		{"过短", key[:19], codeFor(key[:19]), 0},
		{"过长", append(key, 0), "755224", 0},
		{"未配置", zeros, codeFor(zeros), 0},
		{"首个时间步之前", key, "755224", -1},
		{"缺少验证码", key, "", 0},
		{"前导空格", key, " 05924", 1234567890},
		{"缺少前导零", key, "5924", 1234567890},
		{"附加空格", key, "755224 ", 0},
		{"字母", key, "75522A", 0},
		{"换行", key, "75522\n", 0},
		{"全角数字", key, "７５５２２４", 0},
		{"错误的验证码", key, "755225", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			step, ok := VerifyTOTP(tt.secret, tt.code, time.Unix(tt.unix, 0), -1)
			assert.False(t, ok)
			assert.Zero(t, step)
		})
	}
}

// FuzzVerifyTOTP 检查六位码的严格匹配、窗口上下界和时间步单调性。
func FuzzVerifyTOTP(f *testing.F) {
	f.Add(int64(0), int64(-1), "755224")
	f.Add(int64(1234567890), int64(0), "005924")
	f.Add(int64(-1), int64(-1), "755224")
	f.Add(int64(math.MaxInt64), int64(math.MaxInt64), "000000")
	f.Fuzz(func(t *testing.T, unix, last int64, code string) {
		key := []byte(otpVectorKey)
		step, ok := VerifyTOTP(key, code, time.Unix(unix, 0), last)
		if !ok {
			require.Zero(t, step)
			return
		}
		require.GreaterOrEqual(t, unix, int64(0))
		require.GreaterOrEqual(t, step, max(int64(0), unix/30-1))
		require.LessOrEqual(t, step, unix/30+1)
		require.Greater(t, step, last)
		require.Equal(t, fmt.Sprintf("%06d", hotpValue(key, uint64(step))%1_000_000), code)
	})
}
