package device

import (
	"fmt"

	"iot/internal/contracts"
)

type accessConflict string

func (e accessConflict) Error() string { return string(e) }
func (e accessConflict) Unwrap() error { return contracts.ErrConfigConflict }

type Binding struct {
	Revision int64
	Product  string
	Version  int
}

func (b Binding) Check(p contracts.AccessProfile) error {
	if b.Revision != p.Revision {
		return accessConflict("接入配置已更新，请重新读取后保存")
	}
	if b.Product != p.ProductID {
		return contracts.ErrInvalidPayload
	}
	return nil
}

const ErrPendingCommands = accessConflict("设备有待完成的下行命令，请在命令结束后切换协议")

func ActiveOTAConflict(job string) error {
	return accessConflict(fmt.Sprintf("OTA 任务 %s 尚未结束", job))
}
