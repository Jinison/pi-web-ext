# bwrap (bubblewrap) linux-aarch64 离线 payload

目标平台：银河麒麟 V10 aarch64（glibc ≈ 2.28）。所有文件均为 ARM aarch64 ELF，未运行过（仅 file/objdump 静态检查）。

## 文件清单

| 文件 | 架构 | 来源 | sha256 | GLIBC 要求 | 兼容性 |
|---|---|---|---|---|---|
| bwrap-0.4.0 | ELF 64-bit LSB pie executable, ARM aarch64, dynamically linked, interpreter /lib/ld-linux-aarch64.so.1 | Ubuntu bionic/focal `bubblewrap_0.4.0-1ubuntu4.1_arm64.deb` — http://ports.ubuntu.com/pool/main/b/bubblewrap/bubblewrap_0.4.0-1ubuntu4.1_arm64.deb | 4448ae0c09dd387d7cd622d80abc188667bb8d042123501ff5c213c8ecd5c055 | GLIBC_2.17 | **兼容** |
| bwrap-0.9.0 | ELF 64-bit LSB pie executable, ARM aarch64 | Ubuntu noble `bubblewrap_0.9.0-1build1_arm64.deb` — http://ports.ubuntu.com/pool/main/b/bubblewrap/bubblewrap_0.9.0-1build1_arm64.deb | 8f72c9615b3ea827ab64aa7c9c1b591883e84c88f66fd3621b4dd57c3c7ee980 | **GLIBC_2.38** | **INCOMPATIBLE**（麒麟 V10 glibc 2.28 不够，勿打包） |
| libcap.so.2.32 | ELF 64-bit LSB shared object, ARM aarch64 | Ubuntu focal `libcap2_2.32-1_arm64.deb` — http://ports.ubuntu.com/pool/main/libc/libcap2/libcap2_2.32-1_arm64.deb | fea33eab45abaeff14a95c3f33aba26c3d022811c4b5e622f31ba30f56bae4d1 | GLIBC_2.17 | 兼容 |
| libselinux.so.1 | ELF 64-bit LSB shared object, ARM aarch64 | Ubuntu bionic `libselinux1_2.7-2build2_arm64.deb` — http://ports.ubuntu.com/pool/main/libs/libselinux/libselinux1_2.7-2build2_arm64.deb | e029f6187c84ab6aee9aea0f9970daf8e7ed44aec2d52477523d4bafa02f49da | GLIBC_2.17 | 兼容 |
| libpcre.so.3 | ELF 64-bit LSB shared object, ARM aarch64 | Ubuntu bionic `libpcre3_8.39-12build1_arm64.deb` — http://ports.ubuntu.com/pool/main/p/pcre3/libpcre3_8.39-12build1_arm64.deb | bc983aa79c916b554b44cddadb112ce2299f728c9e5ec20b05f6622063419c06 | GLIBC_2.17 | 兼容 |

## 依赖关系

- bwrap-0.4.0 DT_NEEDED: `libselinux.so.1`, `libcap.so.2`, `libc.so.6`, `ld-linux-aarch64.so.1`
- libselinux.so.1 (2.7) DT_NEEDED: `libpcre.so.3`, `libdl.so.2`, `libc.so.6`
- libcap.so.2.32 → 仅 libc；libpcre.so.3 → 仅 libpthread/libc
- `libc.so.6` / `ld-linux-aarch64.so.1` 由目标机系统提供，不需打包。

## 部署说明（集成方）

1. 主 bwrap 使用 **bwrap-0.4.0**（GLIBC_2.17 ≤ 2.28，麒麟 V10 可跑）。bwrap-0.9.0 仅供 glibc ≥ 2.38 环境参考，不要交付。
2. 若目标机系统已存在 libcap.so.2 / libselinux.so.1 / libpcre.so.3，可优先用系统库；否则将本目录三个 .so 与 bwrap-0.4.0 一起放置，并用 wrapper 或 LD_LIBRARY_PATH 指向：
   ```
   LD_LIBRARY_PATH=<payload_dir> <payload_dir>/bwrap-0.4.0 --version
   ```
   注意 bwrap 需要内核 user namespaces / setuid 权限策略，交付后建议在目标机做一次 `--ro-bind / /` 冒烟测试。
3. 验证架构：`file bwrap-0.4.0` 应输出 "ARM aarch64"。

## 提取方法（复现）

```sh
curl -O http://ports.ubuntu.com/pool/main/b/bubblewrap/bubblewrap_0.4.0-1ubuntu4.1_arm64.deb
ar x bubblewrap_0.4.0-1ubuntu4.1_arm64.deb   # 得 data.tar.xz
tar xf data.tar.xz usr/bin/bwrap
```

库文件同法（libcap2 / libselinux1 / libpcre3 对应 .deb）。GLIBC 要求核查：`objdump -T <file> | grep -oE 'GLIBC_[0-9.]+' | sort -Vu | tail -1`，结果必须 ≤ 2.28。
