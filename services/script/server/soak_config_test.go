package server

import (
	"cmp"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	soakDuration = "IOT_TEST_SCRIPT_SOAK_DURATION"
	soakInterval = "IOT_TEST_SCRIPT_SOAK_INTERVAL"
	soakRate     = "IOT_TEST_SCRIPT_SOAK_RATE"
	soakCores    = "IOT_TEST_SCRIPT_SOAK_CORES"
)

type soakConfig struct {
	duration, interval time.Duration
	rate, cores        int
}

func parseSoak(getenv func(string) string) (soakConfig, error) {
	var c soakConfig
	var err error
	c.duration, err = time.ParseDuration(getenv(soakDuration))
	if err != nil || c.duration < 2*time.Second || c.duration > 24*time.Hour {
		return c, errors.New("请显式设置 " + soakDuration + "，范围为 2s 至 24h")
	}
	c.interval, err = time.ParseDuration(cmp.Or(getenv(soakInterval), min(time.Minute, c.duration/2).String()))
	// 只保存采样点，限制日志量，使整轮结果可随测试报告保留。
	if err != nil || c.interval < time.Second || c.interval > c.duration/2 ||
		c.duration%c.interval != 0 || c.duration/c.interval > 2880 {
		return c, errors.New(soakInterval + " 至少 1s，且必须将测试时长等分为 2～2880 段")
	}
	c.rate, err = strconv.Atoi(cmp.Or(getenv(soakRate), "500"))
	if err != nil || c.rate < 1 || c.rate > 500 {
		return c, errors.New(soakRate + " 必须为每秒 1～500 条")
	}
	c.cores, err = strconv.Atoi(cmp.Or(getenv(soakCores), "4"))
	if err != nil || c.cores < 1 || c.cores > 4 {
		return c, errors.New(soakCores + " 必须在 1～4 之间")
	}
	return c, nil
}

func (c soakConfig) env() map[string]string {
	return map[string]string{
		soakDuration: c.duration.String(), soakInterval: c.interval.String(),
		soakRate: strconv.Itoa(c.rate), soakCores: strconv.Itoa(c.cores),
	}
}

func TestSoakConfig(t *testing.T) {
	env := map[string]string{soakDuration: "24h"}
	read := func(key string) string { return env[key] }
	day, err := parseSoak(read)
	require.NoError(t, err)
	require.Equal(t, soakConfig{24 * time.Hour, time.Minute, 500, 4}, day)
	env = soakConfig{30 * time.Second, 5 * time.Second, 10, 1}.env()
	short, err := parseSoak(read)
	require.NoError(t, err)
	require.Equal(t, soakConfig{30 * time.Second, 5 * time.Second, 10, 1}, short)
	for _, tc := range []struct{ key, value string }{
		{soakDuration, ""},
		{soakDuration, "25h"},
		{soakDuration, "500ms"},
		{soakDuration, "24h"},
		{soakInterval, "0s"},
		{soakInterval, "7s"},
		{soakInterval, "30s"},
		{soakRate, "0"},
		{soakRate, "501"},
		{soakCores, "none"},
		{soakCores, "5"},
	} {
		env = short.env()
		env[tc.key] = tc.value
		_, err := parseSoak(read)
		require.Error(t, err, "%s=%s", tc.key, tc.value)
	}
}
