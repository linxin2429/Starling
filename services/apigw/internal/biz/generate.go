package biz

// 端口的 mock 按定义文件分别生成（各子领域任务各自生成自己的 mock 文件，互不重写，设计第 18 节）。
//go:generate mockgen -source=ports.go -destination=mock/mock_ports.go -package=mock
