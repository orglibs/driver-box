package internal

import (
	"fmt"
	"net"

	"go.uber.org/zap"
)

// A Read is a stream chunk, not necessarily a complete Modbus frame. Capture
// bytes before parsing so partial reads and invalid headers remain observable.
type reverseProtocolLogConn struct {
	net.Conn
	log *zap.Logger
}

func wrapReverseProtocolLog(conn net.Conn, conf *ConnectionConfig) net.Conn {
	if !conf.ProtocolLogEnabled {
		return conn
	}
	return &reverseProtocolLogConn{
		Conn: conn,
		log: modbusLog().With(
			zap.String("connectionKey", conf.ConnectionKey),
			zap.String("remoteAddr", conn.RemoteAddr().String()),
		),
	}
}

func (c *reverseProtocolLogConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 || err != nil {
		if entry := c.log.Check(zap.InfoLevel, "modbus reverse protocol rx"); entry != nil {
			entry.Write(zap.Int("bytes", n), zap.String("data", fmt.Sprintf("% X", p[:n])), zap.Error(err))
		}
	}
	return n, err
}

func (c *reverseProtocolLogConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if len(p) > 0 || err != nil {
		if entry := c.log.Check(zap.InfoLevel, "modbus reverse protocol tx"); entry != nil {
			// Do not label the unsent suffix of a short/failed write as sent.
			entry.Write(zap.Int("bytes", n), zap.Int("requestedBytes", len(p)),
				zap.String("data", fmt.Sprintf("% X", p[:n])), zap.Error(err))
		}
	}
	return n, err
}
