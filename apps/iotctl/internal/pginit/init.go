package pginit

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

// Init 初始化一项服务。仅初建角色时写密码，不接管其他所有者的库，不操作任何业务表。
func Init(ctx context.Context, cfg Config, service string, strict bool) error {
	u, err := cfg.validate(service, strict)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	admin, err := db.Open(ctx, cfg.connection(*u, "postgres"))
	if err != nil {
		return fmt.Errorf("pg: 管理连接: %w", safeError(err))
	}
	defer admin.Close()
	name := "iot_" + service
	// CREATE DATABASE 不能放在事务中。会话锁覆盖角色事务、创建库和目标库内的授权事务。
	// 本次命令独占的管理池只有一条连接，退出时关闭整个池，同时释放会话锁。
	err = admin.Conn(ctx).Connection(func(conn *gorm.DB) error {
		const lock = "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtextextended(?, 0))"
		if err := conn.Exec(lock, "iotctl.pg."+service).Error; err != nil {
			return err
		}
		if err := prepare(conn, cfg, service); err != nil {
			return err
		}
		return initializeSchema(ctx, cfg, *u, service)
	})
	if err != nil {
		return fmt.Errorf("pg: 初始化 %s: %w", name, safeError(err))
	}
	return nil
}

// conflict 只由本包生成，内容为白名单内的对象名与失败原因。
type conflict string

func (e conflict) Error() string { return string(e) }

// 避免向终端回显驱动的 DSN、SQL 错误上下文或服务器返回的敏感值。
func safeError(err error) error {
	if e, ok := errors.AsType[conflict](err); ok {
		return e
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if e, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err); ok {
		return fmt.Errorf("数据库操作失败，SQLSTATE %s", e.SQLState())
	}
	return errors.New("请检查 PostgreSQL 主库地址、管理凭据与授权")
}

func prepare(conn *gorm.DB, cfg Config, service string) error {
	name, owner := "iot_"+service, service+"_migrator"
	var current struct {
		Owner    string
		Disabled bool
	}
	const inspect = `SELECT pg_catalog.pg_get_userbyid(datdba) AS owner,
		NOT datallowconn OR datconnlimit = 0 AS disabled FROM pg_catalog.pg_database WHERE datname = ?`
	if err := conn.Raw(inspect, name).Scan(&current).Error; err != nil {
		return err
	}
	if current.Disabled {
		return conflict("已有数据库暂停连接，请核对授权并恢复后重试")
	}
	if current.Owner != "" && current.Owner != owner {
		return conflict("已有数据库所有者与 " + owner + " 不符，拒绝接管")
	}
	if err := conn.Transaction(func(tx *gorm.DB) error {
		if service == "rule" {
			if err := ensureSinkGroup(tx); err != nil {
				return err
			}
		}
		for _, r := range cfg.roles(service) {
			if err := ensureRole(tx, service+"_"+r.suffix, r); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// 所有标识符只由校验过的服务名与固定后缀组成。新库收回 PUBLIC 权限之前不允许普通连接。
	if current.Owner == "" {
		create := "CREATE DATABASE " + name + " OWNER " + owner +
			" TEMPLATE template0 ENCODING 'UTF8' CONNECTION LIMIT 0"
		if err := conn.Exec(create).Error; err != nil {
			return err
		}
	}
	return grantConnections(conn, service, current.Owner == "")
}

func grantConnections(conn *gorm.DB, service string, created bool) error {
	name := "iot_" + service
	return conn.Transaction(func(tx *gorm.DB) error {
		users := grantees(service)
		var monitor bool
		const check = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'iot_monitor')"
		if err := tx.Raw(check).Scan(&monitor).Error; err != nil {
			return err
		}
		if monitor {
			users += ", iot_monitor"
		}
		if err := statements(tx,
			"REVOKE ALL ON DATABASE "+name+" FROM PUBLIC",
			"GRANT CONNECT ON DATABASE "+name+" TO "+users,
		); err != nil {
			return err
		}
		if created {
			return tx.Exec("ALTER DATABASE " + name + " CONNECTION LIMIT -1").Error
		}
		return nil
	})
}

func grantees(service string) string {
	users := service + "_app, " + service + "_platform, " + service + "_ro"
	if hasPurgeRole(service) {
		users += ", " + service + "_purge"
	}
	if service == "pki" {
		users += ", pki_importer"
	}
	switch service {
	case "rule":
		users += ", rule_sink_app"
	case "data":
		users += ", data_writer_app"
	}
	return users
}

func ensureRole(tx *gorm.DB, name string, role role) error {
	isSink := strings.HasPrefix(role.suffix, "sink_")
	var valid bool
	res := tx.Raw(`SELECT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole
		AND NOT rolreplication AND rolbypassrls = ?
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid AND NOT
			(? AND pg_catalog.pg_get_userbyid(m.roleid)='rule_sink_app' AND m.inherit_option
				AND NOT m.admin_option AND NOT m.set_option))
		AND (NOT ? OR rolinherit)
		AND (NOT ? OR NOT rolinherit)
		AND (NOT ? OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.roleid=r.oid))
		FROM pg_catalog.pg_roles r WHERE rolname = ?`, role.suffix == "platform", isSink,
		isSink || role.suffix == "writer_app", role.suffix == "purge",
		isSink || role.suffix == "writer_app" || role.suffix == "purge", name).Scan(&valid)
	switch {
	case res.Error != nil:
		return res.Error
	case res.RowsAffected == 0:
		if role.password == "" {
			return conflict("缺少新角色 " + name + " 的口令文件")
		}
		if err := createRole(tx, name, role); err != nil {
			return err
		}
	case !valid:
		return conflict("已有角色 " + name + " 的属性或角色成员关系不符合 PG-03")
	}
	if isSink {
		// 成员继承列权限但不能 SET ROLE 或转授。session_user 始终指向独立组登录名。
		if err := tx.Exec("GRANT rule_sink_app TO " + name + " WITH INHERIT TRUE, SET FALSE").Error; err != nil {
			return err
		}
	}
	prefix := "ALTER ROLE " + name + " SET "
	return statements(tx,
		prefix+"statement_timeout = '"+role.statement+"'",
		prefix+"lock_timeout = '"+role.lock+"'",
		prefix+"idle_in_transaction_session_timeout = '"+role.idle+"'",
	)
}

// createRole 使用扩展协议的绑定参数传入口令。SQL 和客户端追踪均不拼入口令。
// PostgreSQL 在事务内引用该值，异常只传播 SQLSTATE，提交或回滚后临时设置自动消失。
func createRole(tx *gorm.DB, name string, role role) error {
	attributes := "NOBYPASSRLS"
	switch role.suffix {
	case "platform":
		attributes = "BYPASSRLS"
	case "purge":
		attributes = "NOBYPASSRLS NOINHERIT"
	}
	if err := statements(tx,
		"SET LOCAL password_encryption = 'scram-sha-256'",
		"SET LOCAL log_parameter_max_length = 0",
		"SET LOCAL log_parameter_max_length_on_error = 0",
	); err != nil {
		return err
	}
	const bind = "SELECT pg_catalog.set_config('iotctl.role_password', ?, true)"
	if err := tx.Exec(bind, role.password).Error; err != nil {
		return err
	}
	return tx.Exec(`DO $init$
	BEGIN
		EXECUTE pg_catalog.format('CREATE ROLE ` + name + ` LOGIN NOSUPERUSER NOCREATEDB
			NOCREATEROLE NOREPLICATION ` + attributes + ` PASSWORD %L',
			pg_catalog.current_setting('iotctl.role_password'));
	EXCEPTION WHEN OTHERS THEN
		RAISE EXCEPTION 'cannot create service role' USING ERRCODE = SQLSTATE;
	END $init$`).Error
}

func initializeSchema(ctx context.Context, cfg Config, u url.URL, service string) error {
	target, err := db.Open(ctx, cfg.connection(u, "iot_"+service))
	if err != nil {
		return fmt.Errorf("pg: 打开目标库: %w", err)
	}
	defer target.Close()
	owner, app, ro, platform := service+"_migrator", service+"_app", service+"_ro", service+"_platform"
	defaults := "ALTER DEFAULT PRIVILEGES FOR ROLE " + owner
	local := defaults + " IN SCHEMA public "
	return target.Conn(ctx).Transaction(func(tx *gorm.DB) error {
		var schemaOwner string
		const ownerSQL = `SELECT pg_catalog.pg_get_userbyid(nspowner)
			FROM pg_catalog.pg_namespace WHERE nspname = 'public'`
		if err := tx.Raw(ownerSQL).Scan(&schemaOwner).Error; err != nil {
			return err
		}
		if schemaOwner != "pg_database_owner" && schemaOwner != owner {
			return conflict("public schema 不存在或归属其他角色，拒绝接管")
		}
		// 按 schema 的默认权限只能叠加，函数的 PUBLIC EXECUTE 必须先按所有者在本库全局撤销。
		return statements(tx,
			"ALTER SCHEMA public OWNER TO "+owner,
			"REVOKE ALL ON SCHEMA public FROM PUBLIC",
			"GRANT USAGE ON SCHEMA public TO "+grantees(service),
			local+"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "+app,
			local+"GRANT USAGE, SELECT ON SEQUENCES TO "+app,
			local+"GRANT SELECT ON TABLES TO "+ro,
			defaults+" REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC",
			local+"REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC",
			local+"GRANT EXECUTE ON FUNCTIONS TO "+app+", "+platform,
			"CREATE EXTENSION IF NOT EXISTS pg_stat_statements",
		)
	})
}

func statements(conn *gorm.DB, sqls ...string) error {
	for _, q := range sqls {
		if err := conn.Exec(q).Error; err != nil {
			return err
		}
	}
	return nil
}

// ensureSinkGroup 仅创建权限容器，不赋予 LOGIN 或任何表级默认权限。已有角色
// 的属性与成员均需复核，防止将业务列权限交给保留名、其他服务或可转授权的登录。
func ensureSinkGroup(tx *gorm.DB) error {
	var valid bool
	res := tx.Raw(`SELECT NOT r.rolcanlogin AND NOT r.rolsuper AND NOT r.rolcreatedb
		AND NOT r.rolcreaterole AND NOT r.rolreplication AND NOT r.rolbypassrls
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid)
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m
			JOIN pg_catalog.pg_roles u ON u.oid=m.member WHERE m.roleid=r.oid AND
			(m.admin_option OR m.set_option OR NOT m.inherit_option OR NOT u.rolcanlogin OR NOT u.rolinherit
				OR u.rolsuper OR u.rolbypassrls OR u.rolcreaterole OR u.rolcreatedb OR u.rolreplication
				OR u.rolname='rule_sink_confirmed'
				OR u.rolname !~ '^rule_sink_[a-z]([a-z0-9_]{0,29}[a-z0-9])?$'
				OR EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members other
					WHERE other.roleid=u.oid OR (other.member=u.oid AND other.roleid<>r.oid))))
		FROM pg_catalog.pg_roles r WHERE r.rolname='rule_sink_app'`).Scan(&valid)
	switch {
	case res.Error != nil:
		return res.Error
	case res.RowsAffected == 0:
		return tx.Exec("CREATE ROLE rule_sink_app NOLOGIN NOSUPERUSER NOCREATEDB " +
			"NOCREATEROLE NOREPLICATION NOBYPASSRLS").Error
	case !valid:
		return conflict("已有 rule_sink_app 必须是无特权、仅授权给合法转发登录的 NOLOGIN 角色")
	default:
		return nil
	}
}
