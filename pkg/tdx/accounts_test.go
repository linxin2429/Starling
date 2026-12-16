package tdx

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateBusinessPassword(t *testing.T) {
	t.Parallel()
	valid := "Aa3#" + rand.Text()
	for _, tt := range []struct {
		name, password string
		wantErr        bool
	}{
		{"最短", valid[:8], false},
		{"最长", valid[:4] + strings.Repeat("x", 251), false},
		{"三类", "Aa3" + strings.Repeat("a", 13), false},
		{"过短", valid[:7], true},
		{"过长", strings.Repeat(valid, 10), true},
		{"两类", strings.Repeat("a3", 10), true},
		{"单引号", valid + "'", true},
		{"双引号", valid + "\"", true},
		{"反引号", valid + "`", true},
		{"反斜线", valid + "\\", true},
		{"斜线", valid + "/", true},
		{"换行", valid + "\n", true},
		{"空格", valid + " ", true},
		{"零字节", valid + "\x00", true},
		{"非 ASCII", valid + "中", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateBusinessPassword(tt.password)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidData)
				assert.NotContains(t, err.Error(), tt.password)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestHasBusinessAccount(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		row    []driver.Value
		exists bool
		bad    bool
	}{
		{"缺失", nil, false, false},
		{"普通账号", []driver.Value{0, 1, 0}, true, false},
		{"超级用户", []driver.Value{1, 1, 0}, false, true},
		{"已停用", []driver.Value{0, 0, 0}, false, true},
		{"SYSINFO 开启", []driver.Value{0, 1, 1}, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newFakeDB()
			if tt.row != nil {
				db.results["ins_users"] = fakeResult{cols: []string{"super", "enable", "sysinfo"}, rows: [][]driver.Value{tt.row}}
			}
			c := newTestClient(t, Deps{}, db, &fakeWriter{})
			exists, err := c.HasBusinessAccount(t.Context(), ReaderAccount)
			assert.Equal(t, tt.exists, exists)
			assert.Equal(t, tt.bad, err != nil)
			require.Len(t, db.queries, 1)
			assert.Contains(t, db.queries[0], "WHERE `name` = 'iot_reader'")
		})
	}
}

func TestCreateBusinessAccount(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	ctx := t.Context()
	password := "Aa3#" + rand.Text()
	c.cfg.Password = "Bb4#" + rand.Text()
	for _, name := range []string{"", "root", "iot_other", WriterAccount + "'"} {
		_, err := c.HasBusinessAccount(ctx, name)
		require.ErrorIs(t, err, ErrInvalidIdentifier)
		_, err = c.CreateBusinessAccount(ctx, name, password)
		require.ErrorIs(t, err, ErrInvalidIdentifier)
	}
	for _, p := range []string{"", c.cfg.Password, password + "'"} {
		_, err := c.CreateBusinessAccount(ctx, WriterAccount, p)
		require.ErrorIs(t, err, ErrInvalidData)
	}
	c.cfg.User = ReaderAccount
	_, err := c.CreateBusinessAccount(ctx, WriterAccount, password)
	require.Error(t, err)
	c.cfg.User = "root"
	assert.Empty(t, db.queries)
	assert.Empty(t, db.execLog())

	created, err := c.CreateBusinessAccount(ctx, WriterAccount, password)
	require.NoError(t, err)
	assert.True(t, created)
	require.Len(t, db.execLog(), 1)
	assert.True(t, db.execLog()[0] == "CREATE USER `iot_writer` PASS '"+password+"' SYSINFO 0")

	db.execErr["CREATE USER"] = taosErr(codeUserExists, password)
	created, err = c.CreateBusinessAccount(ctx, WriterAccount, password)
	require.NoError(t, err)
	assert.False(t, created)
	db.execErr["CREATE USER"] = taosErr(0x353, password)
	_, err = c.CreateBusinessAccount(ctx, WriterAccount, password)
	require.ErrorContains(t, err, "0x353")
	assert.NotContains(t, err.Error(), password)
	assert.Nil(t, errors.Unwrap(err))

	db.results["ins_users"] = fakeResult{err: errors.New(password)}
	_, err = c.HasBusinessAccount(ctx, ReaderAccount)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), password)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.HasBusinessAccount(canceled, ReaderAccount)
	assert.ErrorIs(t, err, context.Canceled)
}
