package biz

// SetJoinedHook 设置 AccessKeys 的测试钩子：请求加入或发起共享调用之后调用 fn。须在并发使用之前设置。
func SetJoinedHook(k *AccessKeys, fn func()) { k.joined = fn }
