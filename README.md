# stream-unpack-hdfs

用 Rust 实现的流式解压工具：从**本地文件**或 **SFTP 服务器**读取 tar 包，把里面的
gzip / zip / Unix compress(`.Z`) / 原始文件直接解压并写入 **HDFS 指定目录**。

**核心约束：整个过程中不在本地磁盘落任何临时文件。**

## 工作方式

```
本地文件 / SFTP 远程文件
        │  (tokio AsyncRead)
        ▼
  SyncIoBridge ──► tar 流式解析
                      │
                      ├─ *.gz  ─► flate2 MultiGzDecoder ─┐
                      ├─ *.Z   ─► 内置 LZW 解码器 ────────┼─► HDFS FileWriter (流式写)
                      ├─ *.zip ─► zip 流式读取（逐条）────┘
                      └─ 其他  ─► 原样拷贝
```

- 输入 reader 通过 `tokio-util::SyncIoBridge` 转成同步 `Read`，在 `spawn_blocking` 线程里解析。
- 输出使用 `hdfs-native` 的 `FileWriter::write_bytes(Bytes)`，用 Tokio `Handle::block_on` 驱动；
  每个文件结束时**显式调用 `close()`**，否则 HDFS 文件不会提交。
- zip 使用 `zip::read::read_zipfile_from_stream`，不需要 `Seek`，不缓冲整个压缩包。
- `.Z` 使用内置解码器（LSB-first 位序、9 位起始码宽、256=CLEAR、无结束码），
  只维护不超过 `2^16` 项的 prefix/suffix 字典，不加载整个文件到内存。

## 下载 ARM64 (CentOS) 可执行二进制

仓库内置 GitHub Action：每次 **push**（任意分支或 `v*` 标签）自动交叉编译
`aarch64-unknown-linux-musl` **静态二进制**，CentOS 7/8/9 的 ARM64 机器可直接运行，
不依赖系统 glibc 版本。

两种下载方式（推送完成后在 Actions 页面也能看到摘要链接）：

1. **Release 资产（推荐，无需登录）**： Actions 每次推送会生成 tag 为
   `build-<短commit>` 的预发布 Release，下载其中的
   `stream-unpack-hdfs-aarch64-unknown-linux-musl.tar.gz`（含二进制、`README.md`、
   `config.example.toml`）或单独的二进制文件。
2. **Actions artifact**：进入对应 workflow run 页面，下载
   `stream-unpack-hdfs-aarch64-<短commit>`。

校验：

```bash
sha256sum -c SHA256SUMS
chmod +x stream-unpack-hdfs-aarch64-unknown-linux-musl
./stream-unpack-hdfs-aarch64-unknown-linux-musl --version
```

工作流文件：`.github/workflows/build-arm64.yml`。手动触发也可用（Actions → Run workflow）。

## 配置与加密（重要）

命令行**只接受两个位置参数**：`<SOURCE>`（源路径 / SFTP URL）和 `<HDFS_TARGET>`（HDFS 目标目录）。
其余所有参数（NameNode、覆盖策略、目录层级、SFTP 认证、日志级别）都写在配置文件里，
默认读取当前目录下的 `config.toml`，可用 `--config <FILE>` 或环境变量
`STREAM_UNPACK_CONFIG` 指定其他路径。

### 1. 生成主密钥

```bash
export STREAM_UNPACK_KEY=$(stream-unpack-hdfs --gen-key)
```

把 `STREAM_UNPACK_KEY` 保存到目标机器的环境变量或 secrets 管理中（例如 systemd 的
`EnvironmentFile`）。**主密钥不能写进配置文件**，否则加密失去意义。

### 2. 加密 SFTP 密码

```bash
stream-unpack-hdfs --encrypt '你的密码'
# 输出：enc:v1:YmFzZTY0...
```

也可以从标准输入读取（避免密码留在 shell 历史里）：

```bash
read -rs SFTP_PASS; echo "$SFTP_PASS" | stream-unpack-hdfs --encrypt -
```

把输出的 `enc:v1:...` 填入配置文件的 `sftp.password`。配置中明文密码会被**直接拒绝**。
私钥口令同理写入 `sftp.key_passphrase`。

加密方案：`PBKDF2-HMAC-SHA256(salt, 600000) -> AES-256-GCM`，随机 16 字节 salt +
12 字节 nonce，附带固定 AAD `stream-unpack-hdfs/v1`；密文格式
`enc:v1:base64(salt || nonce || ciphertext+tag)`。密钥错误或密文被篡改都会解密失败。

### 3. 配置文件

复制 `config.example.toml` 为 `config.toml`，按实际情况修改：

```toml
[general]
verbose = false

[hdfs]
namenode = "hdfs://namenode:9000"   # HDFS_TARGET 自带 hdfs:// 时可省略
overwrite = false
strip_components = 0

[sftp]
password = "enc:v1:PASTE_ENCRYPTED_PASSWORD_HERE"
# 或用私钥（二选一，同时存在优先私钥）：
# key_path = "/etc/stream-unpack/id_ed25519"
# key_passphrase = "enc:v1:PASTE_ENCRYPTED_PASSPHRASE_HERE"
```

建议 `chmod 600 config.toml`。所有字段均可省略（使用默认值）。

## 使用

```bash
# 本地 tar 包 -> HDFS（目标 URL 自带 NameNode，无需配置 hdfs.namenode）
stream-unpack-hdfs \
  /data/bundle.tar \
  hdfs://namenode:9000/user/hive/warehouse/output

# SFTP 上的 tar.gz -> HDFS（密码来自 config.toml 的加密字段）
stream-unpack-hdfs \
  sftp://alice@sftp.example.com:22/incoming/bundle.tar.gz \
  /user/hive/warehouse/output

# 指定其他配置文件
stream-unpack-hdfs --config /etc/stream-unpack/prod.toml /data/bundle.tar /user/data/out
```

### 参数

| 位置参数 | 说明 |
| --- | --- |
| `<SOURCE>` | 本地路径、`file://...` 或 `sftp://[user@]host[:port]/path` |
| `<HDFS_TARGET>` | HDFS 目标目录。`hdfs://host:port/path` 或绝对路径（配合配置中的 `hdfs.namenode`） |

| 工具参数 | 说明 |
| --- | --- |
| `-c, --config <FILE>` | 配置文件路径，默认 `./config.toml`（可用 `STREAM_UNPACK_CONFIG`） |
| `--gen-key` | 生成新的主密钥（保存到 `STREAM_UNPACK_KEY`） |
| `--encrypt <TEXT>` | 加密字符串输出 `enc:v1:...`；传 `-` 时从 stdin 读取 |

### 路径映射

| tar 内条目 | 写入 HDFS 的路径 |
| --- | --- |
| `a/b/raw.txt` | `<target>/a/b/raw.txt` |
| `a/b/data.gz` | `<target>/a/b/data` |
| `a/b/data.Z` | `<target>/a/b/data` |
| `a/b/bundle.zip` | `<target>/a/b/<zip 内相对路径>` |

外层若是 `tar.gz` 或 `tar.Z` 会自动识别并先解一层。
包含 `..` 或以 `/` 开头的条目会被拒绝，避免路径穿越。

## 当前限制

- 仅处理 tar 容器；单独一个 `.gz` / `.zip` / `.Z` 文件不作为入口（可先打成 tar）。
- **SFTP 目前不校验主机密钥**（接受任意 host key），仅适用于可信网络/已验证端点。
- 解压是单文件顺序写入；没有并发上传。
- `.Z` 的 CLEAR（字典满了以后重置）按完整重置处理；极少数超大、低压缩比的旧 `.Z`
  文件如果来自特殊 compress 变体，可能不兼容。9→10→11 位码宽增长已通过测试。
- 未做 HDFS Kerberos / delegation token 配置；`hdfs-native` 支持的相关环境变量仍可生效。

## 验证

```bash
cargo test
```

包含：
1. `.Z` 单字面量解码；
2. 跨多次码宽增长的 `.Z` 流（压缩数据由独立编码器生成，并用系统 `uncompress` 交叉验证）；
3. 端到端内存测试：tar 内同时含 raw / gzip / zip / `.Z`，四个目标路径内容逐字节校验；
4. 加密/解密往返、篡改检测、明文密码拒绝；
5. 配置文件解析。

## 依赖要点

- `tokio` / `tokio-util`：异步 IO 与 SyncIoBridge
- `tar` / `flate2` / `zip`：tar、gzip、非 seek 的 zip 流读取
- `russh` + `russh-sftp`：纯 Rust SFTP（使用 `ring` 后端，避免 Windows 上 aws-lc 需要 NASM）
- `hdfs-native`：纯 Rust HDFS 客户端
- `pbkdf2` + `sha2` + `aes-gcm`：配置文件中的密码加密
