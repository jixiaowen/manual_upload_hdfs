# stream-unpack-hdfs

用 Rust 实现的流式解压工具：从**本地文件**或 **SFTP 服务器**读取 tar 包或独立压缩文件，
把 gzip / zip / Unix compress(`.Z`) / 原始文件直接解压并写入 **HDFS 指定目录**。
输入格式按文件头自动识别，不需要靠配置文件或命令行指定。

**核心约束：整个过程中不在本地磁盘落任何临时文件。**

## 工作方式

```
本地文件 / SFTP 远程文件
        │  (tokio AsyncRead)
        ▼
  SyncIoBridge ──► 文件头嗅探（自动剥离 gzip / .Z 外层，最多 4 层）
                      │
                      ├─ tar ─► tar 流式解析 ─┬─ *.gz  ─► MultiGzDecoder ─┐
                      │                       ├─ *.Z   ─► oxiarc-lzw ─────┼─► HDFS FileWriter
                      │                       ├─ *.zip ─► zip 流式读取 ───┘   （流式写）
                      │                       └─ 其他  ─► 原样拷贝
                      ├─ zip ─► zip 流式读取（逐条）─────────────────────► HDFS FileWriter
                      └─ 单文件 ─► 按源文件名去掉压缩后缀 ───────────────► HDFS FileWriter
```

- 输入 reader 通过 `tokio-util::SyncIoBridge` 转成同步 `Read`，在 `spawn_blocking` 线程里解析。
- 输出使用 `hdfs-native` 的 `FileWriter::write_bytes(Bytes)`，用 Tokio `Handle::block_on` 驱动；
  每个文件结束时**显式调用 `close()`**，否则 HDFS 文件不会提交。
- zip 使用 `zip::read::read_zipfile_from_stream`，不需要 `Seek`，不缓冲整个压缩包。
- `.Z` 使用内置解码器（LSB-first 位序、9 位起始码宽、256=CLEAR、无结束码），
  只维护不超过 `2^16` 项的 prefix/suffix 字典，不加载整个文件到内存。

## 下载可执行二进制（麒麟 V10 / x86_64 + aarch64）

仓库内置 GitHub Action：每次 **push**（任意分支或 `v*` 标签）同时构建
**x86_64** 与 **aarch64** 两个动态链接二进制（glibc 2.17 基线），
可直接在**银河麒麟 V10**（SP1/SP2/SP3，glibc 2.28，x86_64 与 aarch64 均可）上运行，
同样兼容 CentOS 7/8/9、RHEL / Rocky / Alma 8/9、openEuler 20.03+、Ubuntu 20.04+。

> 构建基线说明：glibc 向下兼容，在 glibc 2.17 的系统上编译出的产物可以在更高版本系统上运行，
> 因此构建环境使用 manylinux2014（CentOS 7 兼容）镜像。构建后 workflow 会校验产物的
> 最高 GLIBC 符号版本不超过 2.17，避免在麒麟 V10 上出现 `GLIBC_2.xx not found`。

> 为什么不是静态 musl 版：HDFS 的 Kerberos 认证通过 GSSAPI 运行时加载
> `libgssapi_krb5.so`，而静态 musl 不支持 `dlopen`。因此产物为动态链接，
> 目标机需安装 `krb5-libs`（提供 `libgssapi_krb5.so`，麒麟 V10 默认已安装）。

两种下载方式（推送完成后在 Actions 页面也能看到摘要链接）：

1. **Release 资产（推荐，无需登录）**：Actions 每次推送会生成 tag 为
   `build-<短commit>` 的预发布 Release，其中包含两个架构的二进制与压缩包
   （压缩包含二进制、`README.md`、`config.example.toml`）：

   | 平台 | 二进制 | 打包 |
   | --- | --- | --- |
   | x86_64（Intel/AMD/海光/兆芯） | `stream-unpack-hdfs-x86_64-kylin-v10` | `...-x86_64-kylin-v10.tar.gz` |
   | aarch64（飞腾/鲲鹏） | `stream-unpack-hdfs-aarch64-kylin-v10` | `...-aarch64-kylin-v10.tar.gz` |

2. **Actions artifact**：进入对应 workflow run 页面，分别下载
   `stream-unpack-hdfs-x86_64-kylin-v10-<短commit>` 和
   `stream-unpack-hdfs-aarch64-kylin-v10-<短commit>`。

校验与试运行（`uname -m` 输出 `x86_64` 或 `aarch64`，取对应文件）：

```bash
sha256sum -c SHA256SUMS
chmod +x stream-unpack-hdfs-<arch>-kylin-v10
./stream-unpack-hdfs-<arch>-kylin-v10 --version
```

工作流文件：`.github/workflows/build-linux.yml`。手动触发也可用（Actions → Run workflow），
可指定 Rust 工具链版本；若仓库已开通 arm64 runner，勾选 `native_arm_runner` 可跳过 QEMU 模拟、显著提速。

## 配置与加密（重要）

命令行**只接受两个位置参数**：`<SOURCE>`（源路径 / SFTP URL）和 `<HDFS_TARGET>`（HDFS 目标目录）。
其余所有参数（Hadoop 配置目录、Kerberos、覆盖策略、目录层级、SFTP 认证、日志级别）都写在配置文件里，
默认读取当前目录下的 `config.toml`，可用 `--config <FILE>` 或环境变量
`STREAM_UNPACK_CONFIG` 指定其他路径。

**HDFS 始终以 Kerberos 方式连接**，NameService 直接取自 Hadoop 配置目录中 `core-site.xml`
的 `fs.defaultFS`（支持 HA nameservice 与 `viewfs://`），**不再需要在配置文件里写 namenode**。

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
# Hadoop 客户端配置目录；省略时读环境变量 HADOOP_CONF_DIR 或 HADOOP_HOME/etc/hadoop
hadoop_conf_dir = "/etc/hadoop/conf"
overwrite = false
strip_components = 0

[kerberos]
# 留空：用 kinit 得到的默认 ccache（可通过 KRB5CCNAME 指定）
# 或显式指定：
# principal = "hdfs@EXAMPLE.COM"
# keytab = "/etc/security/keytabs/stream-unpack.keytab"
# cache = "FILE:/tmp/krb5cc_1000"   # 与 keytab 二选一

[sftp]
password = "enc:v1:PASTE_ENCRYPTED_PASSWORD_HERE"
# 或用私钥（二选一，同时存在优先私钥）：
# key_path = "/etc/stream-unpack/id_ed25519"
# key_passphrase = "enc:v1:PASTE_ENCRYPTED_PASSPHRASE_HERE"
```

建议 `chmod 600 config.toml`。所有字段均可省略（使用默认值）。

### 4. HDFS / Kerberos 连接

- `core-site.xml` 中的 `fs.defaultFS`（如 `hdfs://mycluster`）决定要连接的 NameService；
  HA 的 namenode 列表、故障转移等来自 `hdfs-site.xml`，客户端会自动解析。
- 配置目录按以下优先级确定：配置文件 `[hdfs] hadoop_conf_dir` → 环境变量 `HADOOP_CONF_DIR`
  → `HADOOP_HOME/etc/hadoop`。找不到 `core-site.xml` 或 `fs.defaultFS` 时会立即报错。
- 认证方式：
  1. **默认 ccache**：在目标机先 `kinit -kt /path/to/keytab hdfs@EXAMPLE.COM`，
     程序直接使用当前票据（可用 `KRB5CCNAME` 指定其他 ccache）。
  2. **显式 keytab**：在 `[kerberos]` 中同时写 `principal` 与 `keytab`，程序自行获取票据。
  3. **显式 ccache**：写 `principal` 与 `cache`（如 `FILE:/tmp/krb5cc_1000`）。
- 运行时需要系统提供 `libgssapi_krb5.so`（CentOS 上安装包 `krb5-libs` 即可）。
  GSSAPI 需要运行时动态加载，因此发布的是 glibc 动态链接版而非静态 musl 版。
- delegation token 仍然有效：设置 `HADOOP_TOKEN_FILE_LOCATION` 即可。

## 使用

```bash
# 本地 tar 包 -> HDFS（HDFS 地址取自 core-site.xml 的 fs.defaultFS）
stream-unpack-hdfs \
  /data/bundle.tar \
  /user/hive/warehouse/output

# SFTP 上的 tar.gz -> HDFS（密码来自 config.toml 的加密字段）
stream-unpack-hdfs \
  sftp://alice@sftp.example.com:22/incoming/bundle.tar.gz \
  /user/hive/warehouse/output

# 目标写成 hdfs:// URL 也支持，但只取路径部分，host 会被忽略
stream-unpack-hdfs /data/bundle.tar hdfs://mycluster/user/data/out

# 独立 gzip 文件 -> HDFS（输出 /user/data/out/table.csv）
stream-unpack-hdfs \
  /data/table.csv.gz \
  /user/data/out

# 独立 .Z / zip / 未压缩文件同样可以直接作为入口
stream-unpack-hdfs /data/report.Z /user/data/out
stream-unpack-hdfs sftp://alice@sftp.example.com/incoming/bundle.zip /user/data/out
stream-unpack-hdfs /data/notes.txt /user/data/out

# 指定其他配置文件
stream-unpack-hdfs --config /etc/stream-unpack/prod.toml /data/bundle.tar /user/data/out
```

### 参数

| 位置参数 | 说明 |
| --- | --- |
| `<SOURCE>` | 本地路径、`file://...` 或 `sftp://[user@]host[:port]/path` |
| `<HDFS_TARGET>` | HDFS 目标绝对路径（或 `hdfs://<nameservice>/path`）；只使用路径部分 |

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

独立文件入口（自动识别；输出名取源文件 basename 并去掉压缩后缀）：

| SOURCE | 写入 HDFS 的路径 |
| --- | --- |
| `data/table.csv.gz` | `<target>/table.csv` |
| `archive/report.Z` | `<target>/report` |
| `bundle.zip` | `<target>/<zip 内相对路径>` |
| `notes.txt` | `<target>/notes.txt` |

`tar.gz` / `tar.Z`（以及 gzip 包裹 zip 等组合）会自动逐层脱壳后再判断容器类型，
最多剥离 4 层。源路径中的目录层级不会带进 HDFS；tar / zip 内部条目中的 `..`
或以 `/` 开头的路径会被拒绝，避免路径穿越。

## 当前限制

- **SFTP 目前不校验主机密钥**（接受任意 host key），仅适用于可信网络/已验证端点。
- 解压是单文件顺序写入；没有并发上传。
- `.Z` 的 CLEAR（字典满了以后重置）按完整重置处理；极少数超大、低压缩比的旧 `.Z`
  文件如果来自特殊 compress 变体，可能不兼容。9→10→11 位码宽增长已通过测试。
- HDFS 使用 Kerberos 时依赖目标机的 `libgssapi_krb5.so` 与有效票据；程序不负责 `kinit` 的票据续期。

## 验证

```bash
cargo test
```

包含：
1. `.Z` 单字面量解码；
2. 跨多次码宽增长的 `.Z` 流（压缩数据由独立编码器生成，并用系统 `uncompress` 交叉验证）；
3. 端到端内存测试：tar 内同时含 raw / gzip / zip / `.Z`，四个目标路径内容逐字节校验；
4. `tar.gz` 容器，以及独立 gzip / `.Z` / zip / 原始文件入口的路径映射与内容校验；
5. 加密/解密往返、篡改检测、明文密码拒绝；
6. 配置文件解析；
7. `core-site.xml` 中 `fs.defaultFS` 的读取与缺失报错、HDFS 目标路径解析。

## 依赖要点

- `tokio` / `tokio-util`：异步 IO 与 SyncIoBridge
- `tar` / `flate2` / `zip`：tar、gzip、非 seek 的 zip 流读取
- `russh` + `russh-sftp`：纯 Rust SFTP（使用 `ring` 后端，避免 Windows 上 aws-lc 需要 NASM）
- `hdfs-native`：纯 Rust HDFS 客户端（Kerberos 走 GSSAPI 运行时动态加载）
- `roxmltree`：解析 `core-site.xml` 获取 `fs.defaultFS`
- `pbkdf2` + `sha2` + `aes-gcm`：配置文件中的密码加密
