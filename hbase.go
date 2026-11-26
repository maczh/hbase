package hbase

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/sadlil/gologger"
	"github.com/tsuna/gohbase"
	"github.com/tsuna/gohbase/filter"
	"github.com/tsuna/gohbase/hrpc"
)

// hbase 是 MGin 的 Apache HBase 客户端注册插件。
// 基于纯 Go 的 gohbase 客户端(直连 RegionServer, 通过 ZooKeeper 发现集群),
// 通过 app.MGin.UsePlugin("hbase", hbase.HBASE) 加载后, 可像使用其他 MGin 数据库插件一样
// 通过 hbase.HBASE.Get/Put/Delete/Scan 等操作 HBase 表。
type hbase struct {
	mu          sync.RWMutex
	reconnectMu sync.Mutex
	configData  []byte
	conf        *koanf.Koanf
	multi       bool
	tags        []string
	connections map[string]*connection
	closed      bool
}

// connection 保存单个 HBase 集群连接(底层 gohbase Client + AdminClient)及其配置, 便于断线重连。
type connection struct {
	Client        gohbase.Client      // 常规读写客户端
	Admin         gohbase.AdminClient // 管理操作客户端(建表/删表/集群状态)
	connected     bool
	zkquorum      string // zookeeper quorum, 逗号分隔, 必填, 例如 "zk1:2181,zk2:2181"
	zkroot        string // zookeeper znode 父节点, 默认 /hbase
	user          string // 可选, effective user
	readTimeout   int    // Region 读超时(秒)
	lookupTimeout int    // Region 定位超时(秒)
	zkTimeout     int    // ZooKeeper 会话超时(秒)
}

// Row 表示 HBase 中一行的数据。
type Row struct {
	Key    string                       // 行键
	Values map[string]map[string][]byte // 列族 -> (列限定符 -> 值)
}

// 单连接时使用固定 tag "0"
const defaultTag = "0"

// Hbase 是插件全局实例, 在 main.go 中通过 mgin.MGin.UsePlugin("hbase", hbase.Hbase) 注册。
var Hbase = &hbase{}

// logger 复用 MGin 统一的日志组件
var logger = gologger.GetLogger()

// QueryOption 是 Get/Scan 等查询类 RPC 的可选参数(列族过滤、过滤器等)。
type QueryOption = func(hrpc.Call) error

// WithFamilies 限定只返回指定的列族/列限定符, families 格式为 列族 -> []列限定符。
func WithFamilies(families map[string][]string) QueryOption {
	return hrpc.Families(families)
}

// WithFilter 给查询附加 HBase 过滤器(前缀过滤、行键过滤等), 见 github.com/tsuna/gohbase/filter。
func WithFilter(f filter.Filter) QueryOption {
	return hrpc.Filters(f)
}

// Init 由 MGIN 框架在加载插件时回调, configData 为配置中心下发的 hbase-*.yml 原始内容。
func (m *hbase) Init(configData []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connections == nil {
		m.connections = make(map[string]*connection)
	}
	// Init may be called more than once by a host which reloads plugins. Do not
	// retain clients from the previous configuration.
	for tag, conn := range m.connections {
		closeConnection(conn)
		delete(m.connections, tag)
	}
	m.closed = false
	m.configData = configData
	m.conf = koanf.New(".")
	if err := m.conf.Load(rawbytes.Provider(m.configData), yaml.Parser()); err != nil {
		logger.Error("load hbase config failed, err: " + err.Error())
		return
	}
	m.tags = make([]string, 0)
	m.multi = m.conf.Bool("go.data.hbase.multi")
	if m.multi {
		tags := strings.Split(m.conf.String("go.data.hbase.conns"), ",")
		m.tags = tags
		for _, tag := range tags {
			tag = strings.TrimSpace(tag)
			if tag == "" { continue }
			conn := buildConnFromConfig(m.conf, "go.data.hbase."+tag)
			if err := openConn(conn); err != nil {
				logger.Error("init HBase client failed, tag: " + tag + ", err: " + err.Error())
				continue
			}
			m.connections[tag] = conn
			logger.Info("init HBase client success, tag: " + tag + ", quorum: " + conn.zkquorum)
		}
	} else {
		conn := buildConnFromConfig(m.conf, "go.data.hbase")
		if err := openConn(conn); err != nil {
			logger.Error("init HBase client failed, err: " + err.Error())
			return
	}
		m.connections[defaultTag] = conn
		logger.Info("init HBase client success, quorum: " + conn.zkquorum)
}

// Check 由 MGIN 框架定时(默认5分钟)回调, 检查连接存活, 断线则自动重连。
func (m *hbase) Check() (retErr error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			retErr = fmt.Errorf("hbase health check panicked: %v", recovered)
		}
	}()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return errors.New("hbase is closed")
	}
	conns := make(map[string]*connection, len(m.connections))
	for tag, conn := range m.connections { conns[tag] = conn }
	multi := m.multi
	m.mu.RUnlock()
	if multi {
		for tag, conn := range conns {
			if conn == nil || conn.Client == nil {
				c, err := m.reconnect(conn)
				if err != nil {
					logger.Error("reconnect HBase failed, tag: " + tag + ", err: " + err.Error())
					retErr = err
					continue
				}
				m.replaceConnection(tag, c)
				logger.Info("reconnect HBase success, tag: " + tag)
				continue
			}
			if err := m.ping(conn); err != nil {
				logger.Error("HBase client not healthy, tag: " + tag + ", try reconnect: " + err.Error())
				c, e2 := m.reconnect(conn)
				if e2 != nil {
					logger.Error("reconnect HBase failed, tag: " + tag + ", err: " + e2.Error())
					retErr = e2
					continue
				}
				m.replaceConnection(tag, c)
				logger.Info("reconnect HBase success, tag: " + tag)
			}
		}
	} else {
		conn, ok := conns[defaultTag]
		if !ok || conn == nil || conn.Client == nil {
			c, err := m.reconnect(conn)
			if err != nil {
				logger.Error("reconnect HBase failed, err: " + err.Error())
				return err
			}
			if !m.replaceConnection(defaultTag, c) { return nil, errors.New("hbase is closed") }
			logger.Info("reconnect HBase success")
			return nil
		}
		if err := m.ping(conn); err != nil {
			logger.Error("HBase client not healthy, try reconnect: " + err.Error())
			c, e2 := m.reconnect(conn)
			if e2 != nil {
				logger.Error("reconnect HBase failed, err: " + e2.Error())
				return e2
			}
			m.replaceConnection(defaultTag, c)
			logger.Info("reconnect HBase success")
		}
	}
	return retErr
}

// Close 由 MGIN 框架在退出时回调, 关闭所有 HBase 客户端。
func (m *hbase) Close() {
	defer func() {
		if recovered := recover(); recovered != nil {
			logger.Error("close HBase client panicked: " + fmt.Sprint(recovered))
		}
	}()
	m.mu.Lock()
	if m.closed { m.mu.Unlock(); return }
	m.closed = true
	conns := m.connections
	m.connections = make(map[string]*connection)
	m.mu.Unlock()
	for tag, conn := range conns {
		closeConnection(conn)
		quorum := ""
		if conn != nil { quorum = conn.zkquorum }
		logger.Info("disconnect HBase success, tag: " + tag + ", quorum: " + quorum)
	}
}

// GetConnection 获取(必要时重连)指定 tag 的 HBase 连接。单连接模式下 tag 可传空串。
func (m *hbase) GetConnection(tag ...string) (*connection, error) {
	m.mu.RLock()
	if m.closed { m.mu.RUnlock(); return nil, errors.New("hbase is closed") }
	multi := m.multi
	if !multi {
		conn, ok := m.connections[defaultTag]
		m.mu.RUnlock()
		if !ok || conn == nil {
			return nil, errors.New("hbase connection not initialized")
		}
		if conn.Client == nil {
			c, err := m.reconnect(conn)
			if err != nil {
				logger.Error("reconnect HBase failed, err: " + err.Error())
				return nil, err
			}
			m.replaceConnection(defaultTag, c)
			logger.Info("reconnect HBase success")
			return c, nil
		}
		return conn, nil
	}
	if len(tag) == 0 || strings.TrimSpace(tag[0]) == "" {
		m.mu.RUnlock()
		return nil, errors.New("tag is required for multi connections")
	}
	t := strings.TrimSpace(tag[0])
	conn, ok := m.connections[t]
	m.mu.RUnlock()
	if !ok || conn == nil {
		return nil, errors.New("connection not found for tag: " + t)
	}
	if conn.Client == nil {
		c, err := m.reconnect(conn)
		if err != nil {
			logger.Error("reconnect HBase failed, tag: " + t + ", err: " + err.Error())
			return nil, err
		}
		if !m.replaceConnection(t, c) { return nil, errors.New("hbase is closed") }
		logger.Info("reconnect HBase success, tag: " + t)
		return c, nil
	}
	return conn, nil
}

func (m *hbase) replaceConnection(tag string, next *connection) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed { closeConnection(next); return false }
	old := m.connections[tag]
	m.connections[tag] = next
	if old != nil && old != next { closeConnection(old) }
	return true
}

func closeConnection(conn *connection) {
	if conn != nil && conn.Client != nil { conn.Client.Close() }
}

// reconnect serializes client construction so concurrent health checks and
// requests cannot create multiple replacement clients for the same outage.
func (m *hbase) reconnect(c *connection) (*connection, error) {
	m.reconnectMu.Lock()
	defer m.reconnectMu.Unlock()
	return reconnect(c)
}

// Client 返回底层的 gohbase.Client, 供需要高级用法(批量、CheckAndPut、原生 Scan 等)的场景使用。
// 调用方需自行管理扫描器的 Close。
func (m *hbase) Client(tag string) (gohbase.Client, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	if conn.Client == nil { return nil, errors.New("hbase client is unavailable") }
	return conn.Client, nil
}

// AdminClient 返回底层的 gohbase.AdminClient, 供建表/删表/快照/集群状态等管理操作使用。
func (m *hbase) AdminClient(tag string) (gohbase.AdminClient, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	if conn.Admin == nil { return nil, errors.New("hbase admin client is unavailable") }
	return conn.Admin, nil
}

// Ping 探测指定 tag 的 HBase 集群是否可用(通过 AdminClient.ClusterStatus)。
func (m *hbase) Ping(tag ...string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("hbase ping panicked: %v", recovered)
		}
	}()
	conn, err := m.GetConnection(tag...)
	if err != nil {
		return err
	}
	return m.ping(conn)
}

// ---- 读写 API ----

// Get 读取整行(或按 QueryOption 过滤的)数据, 返回 列族->列限定符->值。
// 行不存在时返回空 map, 不报错。单连接模式下 tag 传空串。
func (m *hbase) Get(tag, table, rowKey string, opts ...QueryOption) (map[string]map[string][]byte, error) {
	return m.GetContext(context.Background(), tag, table, rowKey, opts...)
}

// GetContext 带 context 的 Get, 见 Get。
func (m *hbase) GetContext(ctx context.Context, tag, table, rowKey string, opts ...QueryOption) (map[string]map[string][]byte, error) {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	getReq, err := hrpc.NewGetStr(ctx, table, rowKey, opts...)
	if err != nil {
		logger.Error("build hbase get failed, table: " + table + ", err: " + err.Error())
		return nil, err
	}
	if conn == nil || conn.Client == nil { return nil, errors.New("hbase client is unavailable") }
	res, err := conn.Client.Get(getReq)
	if err != nil {
		logger.Error("hbase get failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return nil, err
	}
	return resultToValues(res), nil
}

// Put 写入一行数据, values 格式为 列族->列限定符->值。单连接模式下 tag 传空串。
func (m *hbase) Put(tag, table, rowKey string, values map[string]map[string][]byte) error {
	return m.PutContext(context.Background(), tag, table, rowKey, values)
}

// PutContext 带 context 的 Put, 见 Put。
func (m *hbase) PutContext(ctx context.Context, tag, table, rowKey string, values map[string]map[string][]byte) error {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	putReq, err := hrpc.NewPutStr(ctx, table, rowKey, values)
	if err != nil {
		logger.Error("build hbase put failed, table: " + table + ", err: " + err.Error())
		return err
	}
	if conn == nil || conn.Client == nil { return errors.New("hbase client is unavailable") }
	if _, err = conn.Client.Put(putReq); err != nil {
		logger.Error("hbase put failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return err
	}
	return nil
}

// Delete 删除整行或指定的 cells。不传 values 删除整行; 传 values 仅删除对应 cells。
// 单连接模式下 tag 传空串。
func (m *hbase) Delete(tag, table, rowKey string, values map[string]map[string][]byte) error {
	return m.DeleteContext(context.Background(), tag, table, rowKey, values)
}

// DeleteContext 带 context 的 Delete, 见 Delete。
func (m *hbase) DeleteContext(ctx context.Context, tag, table, rowKey string, values map[string]map[string][]byte) error {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	delReq, err := hrpc.NewDelStr(ctx, table, rowKey, values)
	if err != nil {
		logger.Error("build hbase delete failed, table: " + table + ", err: " + err.Error())
		return err
	}
	if conn == nil || conn.Client == nil { return errors.New("hbase client is unavailable") }
	if _, err = conn.Client.Delete(delReq); err != nil {
		logger.Error("hbase delete failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return err
	}
	return nil
}

// Scan 全表(或按 QueryOption 过滤)扫描, 返回行切片。单连接模式下 tag 传空串。
func (m *hbase) Scan(tag, table string, opts ...QueryOption) ([]Row, error) {
	return m.ScanContext(context.Background(), tag, table, opts...)
}

// ScanContext 带 context 的 Scan, 见 Scan。
func (m *hbase) ScanContext(ctx context.Context, tag, table string, opts ...QueryOption) ([]Row, error) {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	scanReq, err := hrpc.NewScanStr(ctx, table, opts...)
	if err != nil {
		logger.Error("build hbase scan failed, table: " + table + ", err: " + err.Error())
		return nil, err
	}
	if conn == nil || conn.Client == nil { return nil, errors.New("hbase client is unavailable") }
	scanner := conn.Client.Scan(scanReq)
	if scanner == nil { return nil, errors.New("hbase scanner is unavailable") }
	defer scanner.Close()
	rows := make([]Row, 0)
	for {
		res, err := scanner.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			logger.Error("hbase scan failed, table: " + table + ", err: " + err.Error())
			return nil, err
		}
		if res == nil {
			break
		}
		rows = append(rows, resultToRow(res))
	}
	return rows, nil
}

// Append 追加(对已有值做字节拼接)指定 cells, 返回追加后的最新值。单连接模式下 tag 传空串。
func (m *hbase) Append(tag, table, rowKey string, values map[string]map[string][]byte) (map[string]map[string][]byte, error) {
	return m.AppendContext(context.Background(), tag, table, rowKey, values)
}

// AppendContext 带 context 的 Append, 见 Append。
func (m *hbase) AppendContext(ctx context.Context, tag, table, rowKey string, values map[string]map[string][]byte) (map[string]map[string][]byte, error) {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	appReq, err := hrpc.NewAppStr(ctx, table, rowKey, values)
	if err != nil {
		logger.Error("build hbase append failed, table: " + table + ", err: " + err.Error())
		return nil, err
	}
	if conn == nil || conn.Client == nil { return nil, errors.New("hbase client is unavailable") }
	res, err := conn.Client.Append(appReq)
	if err != nil {
		logger.Error("hbase append failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return nil, err
	}
	return resultToValues(res), nil
}

// Increment 对计数器 cells 做原子自增, 返回自增后的结果(int64)。values 的值为 8 字节大端编码的增量。
// 单连接模式下 tag 传空串。
func (m *hbase) Increment(tag, table, rowKey string, values map[string]map[string][]byte) (int64, error) {
	return m.IncrementContext(context.Background(), tag, table, rowKey, values)
}

// IncrementContext 带 context 的 Increment, 见 Increment。
func (m *hbase) IncrementContext(ctx context.Context, tag, table, rowKey string, values map[string]map[string][]byte) (int64, error) {
	ctx = nonNilContext(ctx)
	conn, err := m.GetConnection(tag)
	if err != nil {
		return 0, err
	}
	incReq, err := hrpc.NewIncStr(ctx, table, rowKey, values)
	if err != nil {
		logger.Error("build hbase increment failed, table: " + table + ", err: " + err.Error())
		return 0, err
	}
	if conn == nil || conn.Client == nil { return 0, errors.New("hbase client is unavailable") }
	v, err := conn.Client.Increment(incReq)
	if err != nil {
		logger.Error("hbase increment failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return 0, err
	}
	return v, nil
}

// CheckAndPut 当指定 cell 的值等于 expectedValue 时才写入, 返回是否写入成功。单连接模式下 tag 传空串。
func (m *hbase) CheckAndPut(tag, table, rowKey string, values map[string]map[string][]byte, family, qualifier string, expectedValue []byte) (bool, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return false, err
	}
	putReq, err := hrpc.NewPutStr(context.Background(), table, rowKey, values)
	if err != nil {
		logger.Error("build hbase checkandput failed, table: " + table + ", err: " + err.Error())
		return false, err
	}
	if conn == nil || conn.Client == nil { return false, errors.New("hbase client is unavailable") }
	ok, err := conn.Client.CheckAndPut(putReq, family, qualifier, expectedValue)
	if err != nil {
		logger.Error("hbase checkandput failed, table: " + table + ", row: " + rowKey + ", err: " + err.Error())
		return false, err
	}
	return ok, nil
}

// ---- 管理 API ----

// CreateTable 新建表。families 格式为 列族名 -> 列族属性(如 {"MAX_VERSIONS":"1"})。单连接模式下 tag 传空串。
func (m *hbase) CreateTable(tag, table string, families map[string]map[string]string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("hbase create table panicked: %v", recovered)
		}
	}()
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if conn.Admin == nil {
		return errors.New("hbase admin client not initialized")
	}
	createReq := hrpc.NewCreateTable(context.Background(), []byte(table), families)
	if err = conn.Admin.CreateTable(createReq); err != nil {
		logger.Error("hbase create table failed, table: " + table + ", err: " + err.Error())
		return err
	}
	return nil
}

// DeleteTable 删除表。单连接模式下 tag 传空串。
func (m *hbase) DeleteTable(tag, table string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("hbase delete table panicked: %v", recovered)
		}
	}()
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if conn.Admin == nil {
		return errors.New("hbase admin client not initialized")
	}
	delReq := hrpc.NewDeleteTable(context.Background(), []byte(table))
	if err = conn.Admin.DeleteTable(delReq); err != nil {
		logger.Error("hbase delete table failed, table: " + table + ", err: " + err.Error())
		return err
	}
	return nil
}

// ---- 内部辅助函数 ----

// addr 返回连接地址描述, 仅用于日志。
func (c *connection) addr() string {
	return "zk://" + c.zkquorum
}

// ping 通过 AdminClient.ClusterStatus 探测集群可用性。
func (m *hbase) ping(conn *connection) error {
	if conn == nil || conn.Admin == nil {
		return errors.New("hbase admin client not initialized")
	}
	_, err := conn.Admin.ClusterStatus()
	return err
}

func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil { return context.Background() }
	return ctx
}

// reconnect 基于已有连接配置重建 gohbase Client 与 AdminClient, 返回新的 connection。
// 入参为 nil 时返回错误(说明连接从未初始化, 很可能是 zkquorum 缺失)。
func reconnect(c *connection) (*connection, error) {
	if c == nil {
		return nil, errors.New("hbase connection not initialized")
	}
	if strings.TrimSpace(c.zkquorum) == "" {
		return nil, errors.New("hbase zkquorum is required")
	}
	// Never mutate a published connection in place. Callers may still be using
	// it while Check/GetConnection are constructing the replacement.
	next := *c
	opts := []gohbase.Option{}
	if c.user != "" {
		opts = append(opts, gohbase.EffectiveUser(c.user))
	}
	if c.zkroot != "" {
		opts = append(opts, gohbase.ZookeeperRoot(c.zkroot))
	}
	if c.readTimeout > 0 {
		opts = append(opts, gohbase.RegionReadTimeout(time.Duration(c.readTimeout)*time.Second))
	}
	if c.lookupTimeout > 0 {
		opts = append(opts, gohbase.RegionLookupTimeout(time.Duration(c.lookupTimeout)*time.Second))
	}
	if c.zkTimeout > 0 {
		opts = append(opts, gohbase.ZookeeperTimeout(time.Duration(c.zkTimeout)*time.Second))
	}
	next.Client = gohbase.NewClient(c.zkquorum, opts...)
	next.Admin = gohbase.NewAdminClient(c.zkquorum, opts...)
	next.connected = true
	return &next, nil
}

// openConn 在 Init 阶段建立连接(懒连接, 不报错; 真正的连通性由 Check/Ping 验证)。
func openConn(c *connection) error {
	if strings.TrimSpace(c.zkquorum) == "" {
		return errors.New("hbase zkquorum is required")
	}
	opts := []gohbase.Option{}
	if c.user != "" {
		opts = append(opts, gohbase.EffectiveUser(c.user))
	}
	if c.zkroot != "" {
		opts = append(opts, gohbase.ZookeeperRoot(c.zkroot))
	}
	if c.readTimeout > 0 {
		opts = append(opts, gohbase.RegionReadTimeout(time.Duration(c.readTimeout)*time.Second))
	}
	if c.lookupTimeout > 0 {
		opts = append(opts, gohbase.RegionLookupTimeout(time.Duration(c.lookupTimeout)*time.Second))
	}
	if c.zkTimeout > 0 {
		opts = append(opts, gohbase.ZookeeperTimeout(time.Duration(c.zkTimeout)*time.Second))
	}
	c.Client = gohbase.NewClient(c.zkquorum, opts...)
	c.Admin = gohbase.NewAdminClient(c.zkquorum, opts...)
	c.connected = true
	return nil
}

// buildConnFromConfig 从 koanf 读取单个连接的配置项。
func buildConnFromConfig(conf *koanf.Koanf, prefix string) *connection {
	conn := &connection{
		zkquorum:      conf.String(prefix + ".zkquorum"),
		zkroot:        conf.String(prefix + ".zkroot"),
		user:          conf.String(prefix + ".user"),
		readTimeout:   conf.Int(prefix + ".readTimeout"),
		lookupTimeout: conf.Int(prefix + ".lookupTimeout"),
		zkTimeout:     conf.Int(prefix + ".zkTimeout"),
	}
	return conn
}

// resultToValues 把 *hrpc.Result 转换为 列族->列限定符->值。
func resultToValues(r *hrpc.Result) map[string]map[string][]byte {
	values := make(map[string]map[string][]byte)
	if r == nil {
		return values
	}
	for _, cell := range r.Cells {
		fam := string(cell.Family)
		qual := string(cell.Qualifier)
		if values[fam] == nil {
			values[fam] = make(map[string][]byte)
		}
		values[fam][qual] = cell.Value
	}
	return values
}

// resultToRow 把 *hrpc.Result 转换为带行键的 Row。
func resultToRow(r *hrpc.Result) Row {
	row := Row{Values: make(map[string]map[string][]byte)}
	if r == nil {
		return row
	}
	if len(r.Cells) > 0 {
		row.Key = string(r.Cells[0].Row)
	}
	row.Values = resultToValues(r)
	return row
}
