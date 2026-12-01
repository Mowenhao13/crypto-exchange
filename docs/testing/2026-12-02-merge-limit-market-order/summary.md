# Merge Validation: Limit/Market Phases 1-4

日期：2026-12-02
源分支：`feat/limit-market-order-design`
目标分支：`main`

## 冲突处理

唯一内容冲突位于
`source/backend-final/internal/gateway/http/order_balance_test.go`：

- `main` 已将模块路径迁移为
  `github.com/Mowenhao13/crypto-exchange/source/backend-final`。
- 功能分支为 Phase 3 测试新增了 `internal/engine` import。

解决方式：保留新模块路径，并同时保留 `internal/engine` 测试依赖。

`go.mod` 同时受到模块路径迁移和 Porcupine 依赖提交影响。合并后保留新模块路径，
将 Porcupine 放在直接依赖区，并删除重复的 indirect 项。

## 验证

| 检查 | 结果 | 日志 |
| --- | --- | --- |
| Build | PASS | `build.log` |
| Go Vet | PASS | `go-vet.log` |
| 全量测试 | PASS | `all-tests.log` |
| Race Detector | PASS | `race-tests.log` |

命令：

```sh
cd source/backend-final
go build ./...
go vet ./...
go test -count=1 ./...
go test -race ./...
```

Race Detector 主要耗时：

- Gateway HTTP：20.168s
- User：10.752s
- Engine：1.904s
