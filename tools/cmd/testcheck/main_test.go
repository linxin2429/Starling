package main

import (
	"strings"
	"testing"
	"testing/fstest"
)

const prefix = "package demo\n\nfunc TestX(t *testing.T) {\n"

func TestCheck(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
	}{
		{"条件中调用 require", "require.Eventually(t, func() bool { require.NoError(t, f()); return true }, a, b)", "TEST-11"},
		{"格式化变体", "assert.Eventuallyf(t, func() bool { require.NoError(t, f()); return true }, a, b, \"m\")", "TEST-11"},
		{"Never", "require.Never(t, func() bool { t.Fatal(1); return true }, a, b)", "TEST-11"},
		{"字段中的用例", "require.Eventually(e.t, func() bool { e.t.FailNow(); return true }, a, b)", "TEST-11"},
		{"CollectT 之外的用例", "require.EventuallyWithT(t, func(c *assert.CollectT) { require.NoError(t, f()) }, a, b)", "当作通过"},
		{"assert 的致命断言", "require.Eventually(t, func() bool { assert.FailNow(t, \"m\"); return true }, a, b)", "等到超时"},
		{"条件中的嵌套函数", "require.Eventually(t, func() bool { g(func() { t.Skip() }); return true }, a, b)", "TEST-11"},
		{"使用 CollectT", "require.EventuallyWithT(t, func(c *assert.CollectT) { require.NoError(c, f()) }, a, b)", ""},
		{"遮蔽外层用例", "require.EventuallyWithT(t, func(t *assert.CollectT) { require.NoError(t, f()) }, a, b)", ""},
		{"条件外断言", "require.Eventually(t, func() bool { return f() == nil }, a, b); require.NoError(t, f())", ""},
		{"条件中的非致命断言", "require.Eventually(t, func() bool { return assert.NoError(t, f()) }, a, b)", ""},
		{"NATS 默认就绪条件", "tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd(\"-js\"))", "TEST-30"},
		{
			"NATS 只等端口",
			"testcontainers.Run(ctx, NATSImage, testcontainers.WithWaitStrategy(wait.ForListeningPort(\"4222/tcp\")))", "TEST-30",
		},
		{"NATS 选项不可见", "tcnats.Run(ctx, testutil.NATSImage, opts...)", "TEST-30"},
		{"NATS 等待就绪", "tcnats.Run(ctx, testutil.NATSImage, testutil.NATSReady())", ""},
		{"NATS 等待日志", "testcontainers.Run(ctx, testutil.NATSImage, testcontainers.WithWaitStrategy(wait.ForLog(\"ready\")))", ""},
		{"其他镜像", "testcontainers.Run(ctx, testutil.ValkeyImage)", ""},
		{"带 shell 的变体", "tcnats.Run(ctx, testutil.NATSImage+\"-alpine\")", ""},
		{"子测试中使用镜像名", "t.Run(\"x\", func(t *testing.T) { start(t, testutil.NATSImage) })", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files, got, err := check(fstest.MapFS{"pkg/a_test.go": {Data: []byte(prefix + "\t" + tc.body + "\n}\n")}})
			if err != nil || files != 1 {
				t.Fatalf("检查 %d 个文件，错误 %v", files, err)
			}
			if tc.want == "" {
				if len(got) != 0 {
					t.Fatalf("误报 %q", got)
				}
				return
			}
			if len(got) != 1 || !strings.HasPrefix(got[0], "pkg/a_test.go:4:") || !strings.Contains(got[0], tc.want) {
				t.Fatalf("得到 %q，期望 %s", got, tc.want)
			}
		})
	}
}

func TestCheckScope(t *testing.T) {
	bad := &fstest.MapFile{Data: []byte(prefix + "\ttcnats.Run(ctx, testutil.NATSImage)\n}\n")}
	files, got, err := check(fstest.MapFS{
		"pkg/a_test.go": bad, "pkg/testutil/mqtest/nats.go": bad, "test/chaos/natscluster/cluster.go": bad,
		"third_party/b/b_test.go": bad, "tmp/c/c_test.go": bad, "api/gen/go/d.go": bad,
		".worktree/d/d_test.go": bad, "docs/e_test.go.txt": bad,
	})
	if err != nil || files != 3 || len(got) != 3 {
		t.Fatalf("检查 %d 个文件，发现 %q，错误 %v", files, got, err)
	}
	if _, _, err := check(fstest.MapFS{"a.txt": bad}); err == nil {
		t.Fatal("没有 Go 文件应失败")
	}
	if _, _, err := check(fstest.MapFS{"a_test.go": {Data: []byte("package")}}); err == nil {
		t.Fatal("语法错误应失败")
	}
}
