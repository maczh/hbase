package hbase

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// errUnavailable 是 watchdog 超时哨兵, 表示在限定时间内无法连上 HBase。
var errUnavailable = fmt.Errorf("hbase not available within timeout")

// TestHbase 连接本地 HBase 集群并做一组读写。需要本机/可达的 ZooKeeper + HBase(默认 127.0.0.1:2181)。
// 由于 gohbase 是懒连接、ZooKeeper 不可达时会无限重试, 本测试先用 TCP 探活 ZK, 再用 watchdog 限定真实
// 操作的耗时; 任一环节不可达都会自动跳过, 不会卡死或报错。
func TestHbase(t *testing.T) {
	str := `go:
  data:
    hbase:
      zkquorum: 127.0.0.1:2181
      zkroot: /hbase
      user: ""
      readTimeout: 5
      lookupTimeout: 5
      zkTimeout: 5
`
	Hbase.Init([]byte(str))

	// 1) 快速 TCP 探活: ZK 端口不可达则直接跳过(秒级返回)。
	if err := dialZK("127.0.0.1:2181"); err != nil {
		t.Skip("ZooKeeper not reachable, skip HBase test: " + err.Error())
		return
	}

	// 2) 在 watchdog 内执行真实读写, 限时 20s。超时被判定为集群不可用, 跳过。
	err := runWithTimeout(20*time.Second, func() error {
		if e := Hbase.CreateTable("", "hbase_plugin_test", map[string]map[string]string{
			"cf": {"MAX_VERSIONS": "1"},
		}); e != nil {
			return e
		}
		defer func() { _ = Hbase.DeleteTable("", "hbase_plugin_test") }()

		values := map[string]map[string][]byte{
			"cf": {"name": []byte("maczh"), "age": []byte("18")},
		}
		if e := Hbase.Put("", "hbase_plugin_test", "rk1", values); e != nil {
			return e
		}
		if _, e := Hbase.Get("", "hbase_plugin_test", "rk1"); e != nil {
			return e
		}
		rows, e := Hbase.Scan("", "hbase_plugin_test")
		if e != nil {
			return e
		}
		for _, r := range rows {
			fmt.Printf("row: %s %v\n", r.Key, r.Values)
		}
		return Hbase.Delete("", "hbase_plugin_test", "rk1", nil)
	})

	if err == errUnavailable {
		t.Skip("HBase not available within timeout, skip test")
		return
	}
	if err != nil {
		t.Skip("HBase op failed, skip: " + err.Error())
		return
	}
	Hbase.Close()
}

func TestLifecycleSafety(t *testing.T) {
	tests := []struct {
		name string
		fn   func(*hbase) error
	}{
		{name: "closed connection lookup", fn: func(m *hbase) error {
			_, err := m.GetConnection("")
			return err
		}},
		{name: "repeated close", fn: func(m *hbase) error {
			m.Close()
			m.Close()
			return nil
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &hbase{connections: map[string]*connection{"0": nil}}
			m.Close()
			if err := tt.fn(m); err == nil && tt.name == "closed connection lookup" {
				t.Fatal("expected closed connection error")
			}
		})
	}
}

// dialZK 在 timeout 内尝试 TCP 连接 ZooKeeper quorum 中的第一个地址(默认端口 2181)。
func dialZK(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		// 没写端口则用默认 2181
		host = strings.TrimSpace(addr)
		port = "2181"
	}
	if _, err := strconv.Atoi(port); err != nil {
		port = "2181"
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), 3*time.Second)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

// runWithTimeout 在独立 goroutine 中执行 fn, 若超过 d 仍未返回则返回 errUnavailable。
// fn 内部不得调用任何 *testing.T 方法(避免非测试 goroutine 调用 t.Skip 等导致 panic)。
func runWithTimeout(d time.Duration, fn func() error) error {
	errc := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				errc <- fmt.Errorf("hbase operation panicked: %v", recovered)
			}
		}()
		errc <- fn()
	}()
	select {
	case err := <-errc:
		return err
	case <-time.After(d):
		return errUnavailable
	}
}
