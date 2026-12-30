package internal

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/fileutil"
	"github.com/orglibs/driver-box/v2/pkg/luautil"
	lua "github.com/yuin/gopher-lua"
	"go.uber.org/zap"
)

// Protect the shared Lua state through table creation, invocation and close.
// Never hold this lock during Export, which may synchronously reload the plugin.
var mockMu sync.Mutex
var ls *lua.LState

func InitMockLua() {
	mockMu.Lock()
	defer mockMu.Unlock()
	if ls == nil {
		path := filepath.Join(config.ResourcePath, "driver", "modbus", "converter.lua")
		if !fileutil.FileExists(path) {
			path = filepath.Join(config.ResourcePath, "driver", "virtual", "converter.lua")
		}
		if fileutil.FileExists(path) {
			l, err := luautil.InitLuaVM(path)
			if err != nil {
				driverbox.Log().Error("init lua vm error", zap.Error(err))
				return
			}
			ls = l
		}
	}
}

func closeMockLua() {
	mockMu.Lock()
	defer mockMu.Unlock()
	if ls != nil {
		luautil.Close(ls)
		ls = nil
	}
}

func (c *connector) mockRead(slaveId uint8, registerType string, address, quantity uint16) (values []uint16, err error) {
	mockMu.Lock()
	defer mockMu.Unlock()
	if c.close.Load() {
		return nil, errors.New("connection closed")
	}
	if ls == nil {
		return nil, errors.New("lua vm is nil")
	}
	mockData, err := luautil.CallLuaMethod(ls, "mockRead", lua.LNumber(slaveId), lua.LString(registerType), lua.LNumber(address), lua.LNumber(quantity))
	if err != nil {
		return
	}
	err = json.Unmarshal([]byte(mockData), &values)
	return
}

func (c *connector) mockWrite(slaveID uint8, registerType primaryTable, address uint16, values []uint16) error {
	mockMu.Lock()
	defer mockMu.Unlock()
	if c.close.Load() {
		return errors.New("connection closed")
	}
	if ls == nil {
		return errors.New("lua vm is nil")
	}
	valueTable := ls.NewTable()
	for _, v := range values {
		valueTable.Append(lua.LNumber(v))
	}
	result, err := luautil.CallLuaMethod(ls, "mockWrite", lua.LNumber(slaveID), lua.LString(registerType), lua.LNumber(address), valueTable)
	if err == nil {
		driverbox.Log().Info("mockWrite result", zap.Any("result", result))
	}
	return err
}
