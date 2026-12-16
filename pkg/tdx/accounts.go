package tdx

import (
	"context"
	"database/sql"
	"errors"
	"math/bits"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/errorx"
)

const (
	// WriterAccount 是 data writer 的固定业务账号（TD-52）。
	WriterAccount = "iot_writer"
	// ReaderAccount 是 data api 的固定业务账号（TD-52）。
	ReaderAccount = "iot_reader"

	// 另一份初始化作业已完成创建时，由调用方重新检查账号属性和实际登录。
	codeUserExists int32 = 0x0350 // TSDB_CODE_MND_USER_ALREADY_EXIST
)

// ValidateBusinessPassword 校验 TDengine 3.4.3.9 业务口令。仅接受可安全写入 PASS 字面量的
// ASCII 子集，禁止引号、反斜线和控制字符。预发布和生产还须通过 pkg/conf 的强度与指纹检查。
func ValidateBusinessPassword(password string) error {
	if len(password) < 8 || len(password) > 255 {
		return ErrInvalidData.WithMessage("业务口令长度须为 8 至 255 字节")
	}
	var classes uint8
	for _, ch := range password {
		switch {
		case 'a' <= ch && ch <= 'z':
			classes |= 1
		case 'A' <= ch && ch <= 'Z':
			classes |= 2
		case '0' <= ch && ch <= '9':
			classes |= 4
		case strings.ContainsRune("!#$%&()*+,-.:<=>?@[]^_{|}~", ch):
			classes |= 8
		default:
			return ErrInvalidData.WithMessage("业务口令含不支持的字符")
		}
	}
	if bits.OnesCount8(classes) < 3 {
		return ErrInvalidData.WithMessage("业务口令须包含大写、小写、数字、特殊字符中的至少三类")
	}
	return nil
}

func (c *Client) checkBusinessAccount(name string) error {
	if c.cfg.User != "root" {
		return errorx.PermissionDenied("TDENGINE_ADMIN_REQUIRED", "业务账号初始化只允许使用 root 管理连接")
	}
	if name != WriterAccount && name != ReaderAccount {
		return ErrInvalidIdentifier.WithMessage("仅支持 TD-52 规定的业务账号")
	}
	return nil
}

// HasBusinessAccount 只查询指定的固定业务账号，存在时要求启用、非超级用户且 SYSINFO 为 0。
// 账号异常直接报错，避免初始化任务擅自恢复已停用的账号或改变既有权限。
func (c *Client) HasBusinessAccount(ctx context.Context, name string) (bool, error) {
	if err := c.checkBusinessAccount(name); err != nil {
		return false, err
	}
	query := "SELECT `super`, `enable`, `sysinfo` FROM information_schema.ins_users WHERE `name` = " + quoteString(name)
	var super, enabled, sysinfo int
	err := c.db.QueryRowContext(ctx, query).Scan(&super, &enabled, &sysinfo)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, accountError(ctx, "查询业务账号失败", err)
	case super != 0 || enabled != 1 || sysinfo != 0:
		return false, errorx.FailedPrecondition("TDENGINE_ACCOUNT_MISMATCH", "要求已启用、非超级用户且 SYSINFO 0")
	default:
		return true, nil
	}
}

// CreateBusinessAccount 仅供 iotctl 按 TD-52 创建固定的 SYSINFO 0 账号。返回是否本次创建。
// 并发重复创建返回 false 和 nil。调用方仍需核对账号属性及登录，绝不覆盖已有口令。
func (c *Client) CreateBusinessAccount(ctx context.Context, name, password string) (bool, error) {
	if err := c.checkBusinessAccount(name); err != nil {
		return false, err
	}
	if err := ValidateBusinessPassword(password); err != nil {
		return false, err
	}
	if password == c.cfg.Password {
		return false, ErrInvalidData.WithMessage("业务账号不得复用 root 口令")
	}

	// taosWS 的参数插值不转义字符串，账号名只取上面两个常量，口令先校验再引用。
	// 此语句包含口令，不经通用 DDL 路径记录 SQL、跟踪属性或原始错误。
	query := strings.Join([]string{"CREATE USER", quoteIdent(name), "PASS", quoteString(password), "SYSINFO 0"}, " ")
	if _, err := c.db.ExecContext(ctx, query); err != nil {
		if code, ok := ServerCode(err); ok && code == codeUserExists {
			return false, nil
		}
		return false, accountError(ctx, "创建业务账号失败", err)
	}
	return true, nil
}

// 服务端可能回显带有口令的 SQL，错误链只保留上下文状态或数字错误码。
func accountError(ctx context.Context, message string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if code, ok := ServerCode(err); ok {
		message += "（代码 0x" + strconv.FormatInt(int64(code), 16) + "）"
	}
	return errInternal.WithMessage(message)
}
