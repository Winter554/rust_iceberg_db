# Linux

## Rust编译环境

```shell
# 1. 获取rust.sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs > rust.sh

# 2. 修改成国内镜像
# 这是用来下载 rustup-init 的， 修改后通过国内镜像下载
# RUSTUP_UPDATE_ROOT="${RUSTUP_UPDATE_ROOT:-https://static.rust-lang.org/rustup}"
RUSTUP_UPDATE_ROOT="https://mirrors.ustc.edu.cn/rust-static/rustup"

# 3. 修改环境变量
# 这让 rustup-init从国内进行下载rust的组件，提高速度
export RUSTUP_DIST_SERVER=https://mirrors.tuna.tsinghua.edu.cn/rustup

# 4. 执行安装
bash rust.sh
# 输入1默认安装

# 5. rust 安装后，会在home目录创建 .cargo/env
# 为了以后都从国内镜像源下载包，可以将上面的环境变量加入到env文件
echo "RUSTUP_DIST_SERVER=https://mirrors.tuna.tsinghua.edu.cn/rustup"  >> $HOME/.cargo/env

# 6. 配置国内镜像源
# 在~/.cargo/config.toml添加如下内容
[source.crates-io]
replace-with = 'tuna-sparse'      # 默认构建用的镜像

[source.tuna-sparse]
registry = "sparse+https://mirrors.tuna.tsinghua.edu.cn/crates.io-index/"

# 添加一个专门用于搜索的 registry
[registries.crates-io]
index = "https://github.com/rust-lang/crates.io-index"   # 指向官方 Git 索引

# 可选
# 强制使用系统的 git 命令行程序来获取依赖和仓库
# 而不是使用 Cargo 内置的 git2 库
# 使用系统 git 命令可以继承已经配置好的 Git 设置
[net]
# 使用系统 Git 命令
git-fetch-with-cli = true
# 降低并行度
retry = 3

# 7. 加载环境变量
source $HOME/.cargo/env

# 8. 查看版本（安装成功）
rustc --version
cargo --version

# 
```

## Visual Studio Code

> 不过其实文件夹是共通的，可能不需要这么麻烦

### 插件

安装插件：

| 插件名              | 功能         | 推荐程度 |
| ---------------- | ---------- | ---- |
| wsl              | WSL连接      | /    |
| rust-analyzer    | rust语言核心支持 | 必备   |
| CodeLLDB         | rust调试器支持  | 必备   |
| Even Better TOML | 配置文件支持     | 必备   |
| Error Lens       | 错误显示增强     | 推荐   |
| Rust Test Lens   | 测试辅助       | 推荐   |
| crates-io        | 依赖管理辅助     | 推荐   |

WSL插件使用，点击对应的WSL环境进行连接

![](assets/2026-06-09-09-52-07-image.png)

### 配置调试环境

安装好插件后，为了让调试功能 (`F5`) 正常工作，你需要在项目根目录下的 `.vscode` 文件夹中创建一个 `launch.json` 文件。

你可以复制下面的配置模板，它是最常用的 CodeLLDB 配置：

```json
{
    // 使用 IntelliSense 了解相关属性。 
    // 悬停以查看现有属性的描述。
    // 欲了解更多信息，请访问: https://go.microsoft.com/fwlink/?linkid=830387
    "version": "0.2.0",
    "configurations": [
        {
            // 运行命令
            "name": "Debug executable project",
            "type": "lldb",
            "request": "launch",
            "cargo": {
                "args": [
                    "run",
                    "--bin=hello_world_cargo"
                ]
            },
            "args": []
        },
        {
            // 测试命令
            "name": "Debug unit tests in executable project",
            "type": "lldb",
            "request": "launch",
            "cargo": {
                "args": [
                    "test",
                    "--bin=hello_world_cargo"
                ]
            }
        },
        {
            "name": "Debug Rust binary",
            "type": "lldb",
            "request": "launch",
            // 这是关键：程序入口，${workspaceFolderBasename} 会自动替换为你的项目文件夹名
            "program": "${workspaceFolder}/target/debug/${workspaceFolderBasename}",
            "args": [],
            "cwd": "${workspaceFolder}",
            "cargo": {
                "args": [
                    "build"
                ]
            }
        }
    ]
}
```

## 原生编译-执行（不推荐）

> 项目简单时，可以使用原生编译。
> 
> 项目复杂时，建议使用包管理工具cargo管理版本、编译、执行、测试等动作
> 
> 注意：vscode的debug功能也依赖于cargo

创建`main.rs`文件，源码如下：

```rust
fn main() {
    println!("Hello, world!");
}
```

通过`rustc`命令编译`main.rs`，生成`main`二进制文件，`./main`执行

```shell
# 编译
rustc main.rs

# 执行
./main

# 预期输出
# Hello, world!
```

# Cargo

Cargo 是 Rust 的构建系统和包管理器。大多数 Rustaceans 都使用 Cargo 来管理他们的 Rust 项目，因为 Cargo 会替你处理许多任务，比如构建代码、下载代码依赖的库并编译这些库。（我们把代码所需要的库称为 **依赖**（*dependencies*）。）

### cargo new

命令：`cargo new project_name`

功能：初始化一个项目，创建项目文件夹，及初始化一些文件配置

会创建

- `Cargo.toml`，`Cargo.toml`是整个项目的管理配置文件

- `src/main.rs`，入口文件

- git项目初始化

### cargo build

命令：`cargo build`

功能：编译构建项目

二进制产物：这条命令会在 `target/debug/hello_cargo` 生成一个可执行文件，而不是放在当前目录下。因为默认构建方式是调试构建（debug build），Cargo 会把可执行文件放在名为 `debug` 的目录中。

可选参数

| 参数名       | 描述            |
| --------- | ------------- |
| --release | release版本编译   |
| --debug   | debug版本编译（默认） |
|           |               |

### cargo run

命令：`cargo run`

功能：编译并执行项目

### cargo check

命令：`cargo check`

功能：该命令快速检查代码确保其可以编译，但并不产生可执行文件

### cargo add

命令：`cargo add lib_name`

功能：添加某个依赖

# 解决rust-analyzer慢问题

rust-analyzer慢的原因

`cargo metadata` 只是第一步。命令执行完后，rust-analyzer 还需要：

1. **索引所有依赖的源码**：即使不加 `--no-deps`，rust-analyzer 也要解析每个依赖 crate 的完整代码（不仅仅是元数据）。像 `serde`、`tokio` 这类库代码量巨大。

2. **构建整个项目的语法树**：为项目中的每个文件建立 AST（抽象语法树）。

3. **持续运行 `cargo check`**：默认开启 `rust-analyzer.checkOnSave` 时，它会频繁运行 `cargo check` 来显示错误

所以，`cargo metadata` 快 ≠ rust-analyzer 快。

### 1. 配置镜像源

```shell
# 在~/.cargo/config.toml添加如下内容
[source.crates-io]
replace-with = 'tuna-sparse'      # 默认构建用的镜像

[source.tuna-sparse]
registry = "sparse+https://mirrors.tuna.tsinghua.edu.cn/crates.io-index/"

# 添加一个专门用于搜索的 registry
[registries.crates-io]
index = "https://github.com/rust-lang/crates.io-index"   # 指向官方 Git 索引

# 可选
# 强制使用系统的 git 命令行程序来获取依赖和仓库
# 而不是使用 Cargo 内置的 git2 库
# 使用系统 git 命令可以继承已经配置好的 Git 设置
[net]
git-fetch-with-cli = true
```

### 2.调整 rust-analyzer 设置

在 VS Code `settings.json` 中添加以下配置：

```json
{
    // 关掉保存时自动检查（改成手动运行 cargo check）
    "rust-analyzer.checkOnSave": false,

    // 限制 rust-analyzer 占用的内存（单位：MB，默认可能很大）
    "rust-analyzer.memory.limit": 2048,

    // 禁用 Primitive 类型的一些高级特性（可以减少计算）
    "rust-analyzer.experimental.procAttrMacros": false
}
```

### 3.常规的清理与重启

有时候就是缓存或进程卡住了

```shell
# 清理缓存
rm -rf ~/.cargo/.package-cache
rm -rf ~/.cargo/registry/cache

# 然后在 VS Code 中重新加载窗口
# Ctrl+Shift+P -> "Developer: Reload Window"
```
