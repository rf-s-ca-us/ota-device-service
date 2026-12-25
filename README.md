# ota-device-service

硬件无关的嵌入式 Linux 板端 OTA 守护服务（Go 纯标准库，零第三方依赖），与云端管控仓 [`ota-cloud-service`](https://github.com/rf-s-ca-us/ota-cloud-service) 对称配对。

## 设计定位

- **单静态二进制**：`CGO_ENABLED=0`，零运行时依赖，同时提供常驻守护进程 `otad` 与命令行客户端 `otactl`（通过符号链接 `/usr/bin/otactl -> /usr/sbin/otad` 或 `otad ctl ...` 调用）。
- **单状态机串行互斥**：开机自检、自动巡检、手动/云端安装、切槽与重启全部进入唯一状态机，彻底消除多脚本竞态写 U-Boot env；状态查询与健康检查不阻塞。
- **硬件无关配置驱动**：不硬编码任何板卡型号、分区设备、R2 地址或特定业务，全部经 `/etc/ota-device/config.json` 由板级 BSP 层注入。
- **本地控制面 + 只读快照**：
  - 控制面：Unix Domain Socket `/run/ota-device/otad.sock`（`0600 root:root`，HTTP + JSON），出站下载走正常 HTTPS（完全不依赖 VPS）；
  - 只读快照：原子写入 `/run/ota-device/state.json`，供屏显 HUD 等零依赖消费。

## 目录结构

```text
cmd/otad/          统一入口（otad 守护进程 / otactl CLI）
internal/config/   JSON 配置加载与校验
internal/sys/      RAUC 状态/进度/Range 探针、U-Boot env、败记档管理与命令抽象
internal/state/    /run/ota-device/state.json 原子写
internal/engine/   核心单状态机（boot_check → selfchecking → idle ↔ installing/switching/rebooting）
internal/api/      Unix Domain Socket HTTP+JSON 服务端与客户端
internal/cli/      otactl 命令行实现
deploy/            通用 systemd 单元与配置样例
```

## 构建与测试

```sh
# Host 全量单测（含竞态检测）
go test -race -v ./...

# 纯静态 arm64 交叉编译
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o bin/otad ./cmd/otad
```

## CLI 速查

```sh
otactl status --json
otactl install https://.../update.raucb --expect-compat lubancat-rk3566-v2 --expect-version 120-abcd1234
otactl install /var/lib/containers/ota/update.raucb --no-reboot --wait
otactl switch-slot B
otactl reboot
otactl poll
otactl job <job_id> --follow
```
