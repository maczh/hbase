# MGin HBase 插件 (github.com/maczh/hbase)

MGin 的 Apache HBase 客户端插件，基于纯 Go 的 [gohbase](https://github.com/tsuna/gohbase) 客户端实现。
通过 ZooKeeper 发现 HBase 集群，直连 RegionServer 进行读写，**无需 Thrift 网关**。

插件架构与 `github.com/maczh/nats`、`github.com/maczh/hive` 保持一致：
- 全局实例 `var HBASE = &Hbase{}`
- 生命周期方法 `Init(configData []byte)` / `Check() error` / `Close()`（`Init` 签名与 NATS 插件一致，以兼容同一版 MGIN）
- 单连接（`"0"`）与多连接（`conns: c1,c2`）两种模式
- koanf 读取 `go.data.hbase.*` 配置；统一 gologger 日志；断线自动重连

## 安装

```bash
go get github.com/maczh/hbase
```

## 在 MGin 中注册

```go
import (
    "github.com/maczh/hbase"
    "github.com/maczh/mgin"
)

func main() {
    app := mgin.Default()
    // 本地配置: go.config.used: hbase  /  prefix.hbase: hbase
    // 配置中心文件: hbase-test.yml
    app.MGin.UsePlugin("hbase", hbase.Hbase)
}
```

## 配置

### 单连接

```yaml
go:
  data:
    hbase:
      zkquorum: 127.0.0.1:2181   # zookeeper quorum, 逗号分隔, 必填
      zkroot: /hbase             # 可选, zookeeper znode 父节点, 默认 /hbase
      user: ""                   # 可选, effective user
      readTimeout: 30            # 可选, Region 读超时(秒)
      lookupTimeout: 30          # 可选, Region 定位超时(秒)
      zkTimeout: 30              # 可选, ZooKeeper 会话超时(秒)
```

### 多连接

```yaml
go:
  data:
    hbase:
      multi: true
      conns: c1,c2
      c1:
        zkquorum: 10.0.0.1:2181
        zkroot: /hbase
      c2:
        zkquorum: 10.0.0.2:2181
        zkroot: /hbase
```

多连接模式下所有读写方法都必须显式传入 `tag`（如 `HBASE.Get("c1", "t", "rk")`）；单连接模式 `tag` 传空串即可。

## API

数据值统一使用 `map[string]map[string][]byte` 表示：**列族 → 列限定符 → 值**（与 `hrpc.NewPutStr` 入参一致，Get 返回值可直接回灌 Put）。

### 写入 / 读取

```go
values := map[string]map[string][]byte{
    "cf": {"name": []byte("maczh"), "age": []byte("18")},
}

// 写入
err := hbase.HBASE.Put("", "user", "rk1", values)

// 读取整行
row, err := hbase.HBASE.Get("", "user", "rk1")
// row => map[string]map[string][]byte{"cf": {"name": []byte("maczh"), "age": []byte("18")}}

// 只读指定列族/列
row, err = hbase.HBASE.Get("", "user", "rk1", hbase.WithFamilies(map[string][]string{"cf": {"name"}}))

// 前缀过滤器扫描(需 github.com/tsuna/gohbase/filter)
rows, err := hbase.HBASE.Scan("", "user", hbase.WithFilter(filter.NewPrefixFilter([]byte("rk"))))
for _, r := range rows {
    fmt.Println(r.Key, r.Values) // r.Key 为行键
}
```

### 删除

```go
// 删除整行
err := hbase.HBASE.Delete("", "user", "rk1", nil)

// 仅删除指定 cells
err = hbase.HBASE.Delete("", "user", "rk1", map[string]map[string][]byte{"cf": {"age": nil}})
```

### 原子操作

```go
// 追加(字节拼接)
newVals, err := hbase.HBASE.Append("", "user", "rk1", map[string]map[string][]byte{"cf": {"visit": []byte("1")}})

// 计数器自增(值为 8 字节大端编码的增量, 返回自增后结果)
cnt, err := hbase.HBASE.Increment("", "counter", "page", map[string]map[string][]byte{"cf": {"hits": encodeInt64(1)}})

// CAS 写入: 仅当 cf:name == []byte("maczh") 时写入
ok, err := hbase.HBASE.CheckAndPut("", "user", "rk1", values, "cf", "name", []byte("maczh"))
```

### 管理操作

```go
// 建表
err := hbase.HBASE.CreateTable("", "user", map[string]map[string]string{
    "cf": {"MAX_VERSIONS": "1"},
})

// 删表
err = hbase.HBASE.DeleteTable("", "user")
```

### 底层客户端逃逸

```go
// 原生 gohbase.Client, 可用于批量(SendBatch)、原生 Scan 等高级用法
cli, err := hbase.HBASE.Client("")
// 原生 gohbase.AdminClient, 用于快照、集群状态等
admin, err := hbase.HBASE.AdminClient("")

// 健康探测
err = hbase.HBASE.Ping("")
```

所有读写方法均有对应的 `...Context(ctx context.Context, ...)` 变体（如 `GetContext`、`PutContext`、`ScanContext`、`DeleteContext`、`AppendContext`、`IncrementContext`），用于传递超时与取消信号。`Init`/`Check`/`Close` 与 NATS 插件签名一致，由 MGIN 框架自动回调。

## 前置条件

- HBase ≥ 1.0 集群，且 ZooKeeper 可达（gohbase 通过 ZK 发现 RegionServer，**不依赖 Thrift 网关**）。
- HBase 服务端开启原生客户端 RPC 端口（默认 60020）。

## 测试

```bash
go test ./... -run TestHbase -v
```

无 HBase 集群时测试会自动跳过；连接被拒不致失败。

## License

MIT
