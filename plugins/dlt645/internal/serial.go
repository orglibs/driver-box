package internal

import (
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
)

// Check the serial driver's arguments without opening a port. Zero values
// select the driver's defaults, and a device may be offline during release.
func validateSerialConfig(c *ConnectionConfig) error {
	if c.Address == "" || c.Address != strings.TrimSpace(c.Address) || strings.ContainsRune(c.Address, 0) {
		return fmt.Errorf("invalid serial address %q", c.Address)
	}
	if c.DataBits != 0 && (c.DataBits < 5 || c.DataBits > 8) {
		return fmt.Errorf("unsupported dataBits %d", c.DataBits)
	}
	if c.StopBits > 2 {
		return fmt.Errorf("unsupported stopBits %d", c.StopBits)
	}
	switch c.Parity {
	case "", "N", "E", "O":
	default:
		return fmt.Errorf("unsupported parity %q", c.Parity)
	}
	if !supportedBaudRate(c.BaudRate) {
		return fmt.Errorf("unsupported baudRate %d", c.BaudRate)
	}
	return nil
}

// Match goburrow/serial v0.1.0's platform-specific rate tables. Windows
// delegates rate support to the device driver via the DWORD BaudRate field.
func supportedBaudRate(rate uint) bool {
	if runtime.GOOS == "windows" {
		return rate <= 0xffffffff
	}
	switch rate {
	case 0, 50, 75, 110, 134, 150, 200, 300, 600, 1200, 1800, 2400, 4800,
		9600, 19200, 38400, 57600, 115200, 230400:
		return true
	case 460800:
		return runtime.GOOS != "darwin"
	case 500000, 576000, 921600, 1000000, 1152000, 1500000, 2000000,
		2500000, 3000000, 3500000, 4000000:
		return runtime.GOOS == "linux"
	}
	return false
}

// Resolve aliases only for comparisons. Keep the configured by-id path for
// opening the device, since its tty number may change after unplugging.
func normalizePortAddress(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(addr); err == nil {
		addr = resolved
	}
	if abs, err := filepath.Abs(addr); err == nil {
		addr = abs
	}
	if runtime.GOOS == "windows" {
		addr = strings.ToUpper(addr)
	}
	return filepath.Clean(addr)
}

func (p *Plugin) checkSerialPorts(ports map[string]string, replacing map[string]bool) error {
	if len(ports) == 0 {
		return nil
	}
	// Do filesystem lookups outside poolMu so unrelated routes stay usable.
	p.poolMu.RLock()
	others := make(map[string]string, len(p.connPool))
	for key, c := range p.connPool {
		if !replacing[key] && !c.virtual {
			others[key] = c.config.Address
		}
	}
	p.poolMu.RUnlock()
	for key, addr := range others {
		if next, ok := ports[normalizePortAddress(addr)]; ok {
			return fmt.Errorf("dlt645 connection %q would reuse active port of %q", next, key)
		}
	}
	return nil
}
