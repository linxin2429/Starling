package biz

// 端口的 mock 按定义文件分别生成（各子领域任务各自生成自己的 mock 文件，互不重写，设计第 19 节）。
//go:generate mockgen -source=ports.go -destination=mock/mock_ports.go -package=mock
//go:generate mockgen -source=versions.go -destination=mock/mock_versions.go -package=mock
//go:generate mockgen -source=tenant_read.go -destination=mock/mock_tenant_read.go -package=mock
//go:generate mockgen -source=policy_read.go -destination=mock/mock_policy_read.go -package=mock
//go:generate mockgen -source=role_resolve.go -destination=mock/mock_role_resolve.go -package=mock
//go:generate mockgen -source=catalog_sync.go -destination=mock/mock_catalog_sync.go -package=mock
//go:generate mockgen -source=app_ports.go -destination=mock/mock_app.go -package=mock
//go:generate mockgen -source=audit_ports.go -destination=mock/mock_audit.go -package=mock
//go:generate mockgen -source=dek_ports.go -destination=mock/mock_dek.go -package=mock
//go:generate mockgen -source=department_ports.go -destination=mock/mock_department.go -package=mock
//go:generate mockgen -source=role_ports.go -destination=mock/mock_role.go -package=mock
//go:generate mockgen -source=user_ports.go -destination=mock/mock_user.go -package=mock
//go:generate mockgen -source=tenant_ports.go -destination=mock/mock_tenant.go -package=mock
//go:generate mockgen -source=auth_ports.go -destination=mock/mock_auth.go -package=mock
//go:generate mockgen -source=session_ports.go -destination=mock/mock_session.go -package=mock
