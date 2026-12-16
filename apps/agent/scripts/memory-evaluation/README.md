# 2026-12-16 记忆对比评测脚本

这里保存三组共用的执行脚本、[对话和评分规则](review.md)、[两份合成样本](samples/)及离线测试。仅在个人仓库的评测分支留存。每组的会话入口是各自分支的 `apps/agent/scripts/memory_eval.py`。

| 组别 | 分支 | 基准 | 运行时 HEAD | 补交评测参数后的提交 |
| --- | --- | --- | --- | --- |
| 禁用记忆 | `codex/mem-eval-off` | bb459e0 | 709895c | 49a3cbf |
| 旧版 | `codex/mem-eval-legacy` | ab0c2dd | a81ef6e | b1918c9 |
| 新版 | `codex/mem-eval-current` | bb459e0 | d5b288d | 5435d30 |

正式运行时，三个工作树各有一处本地修改，将上下文窗口设为 1,000,000。最后一列已包含这处差异，可直接核对当时使用的 Agent 代码。共用脚本在新版评测分支另作一次提交。

## 正式评测工作区

每组使用单独的 Python 进程。工作树位于用户目录下的 `.codex/worktrees/mem-eval-{off,legacy,current}/Icarus`。三组任务目录在 `eval_driver.py` 的 `WORKSPACES` 中指定。每个目录起初只放两份 TSV，九个会话共用本组任务目录和数据目录。控制脚本、评分材料和输出放在任务目录外。

- `run_formal.py` 依次启动禁用、旧版和新版。参数 `--run-dir` 指向独立的输出目录。默认打乱种子为 20261216。
- `ready.py` 选择工作树和记忆身份。`eval_script.py` 只提取 50 条编号原话。`eval_driver.py` 通过 SessionApi 逐轮提交，等主任务与后台任务结束。
- `eval_instrument.py` 和 `eval_snapshot.py` 记录请求、用量和记忆快照。`eval_blind.py` 将匿名回答和组别映射分开。
- `stack.py` 使用 common.yaml 和各组 YAML 管理隔离服务，依赖本地已构建的镜像。Mem0.Dockerfile 使用旧版 apps/mem0 作构建上下文。新版后端镜像标签沿用 aa62d20，该目录的 Git 树与 bb459e0 相同。
- `gateway.py` 转发向量请求和旧版服务的内部模型请求。正式运行时每组向量限额为 2,000，旧版内部对话限额为 500。主模型和新版后台直接请求 DeepSeek，单独计量。

## 离线核对

用 Agent 的 Python 环境在本目录执行以下命令。第二条需要禁用组工作树，使用本地模拟模型和临时目录。

```powershell
python -B -m pytest -q test_eval_script.py test_eval_driver.py test_eval_blind.py test_eval_instrument.py
python -B smoke_driver_local.py
```

正式运行及云端联调会产生真实请求。三个工作区只隔离了起始文件，普通工具仍能访问工作区外的内容。若需复跑，应使用没有个人资料的隔离环境、全新的工作区和空库，并先检查路径与调用预算。不要覆盖历史运行目录。密钥、原始回答、个人文件、请求日志和数据库快照均未归档到 Git。

## 与原始控制目录的差异

- 用户主目录改为动态读取，测试样本改从本目录读取。模拟演练使用临时目录，盲评测试补建了它所引用的 Trace 文件。对话原文、评分条件和正式执行顺序保持不变。`review.md` 保留运行前的时态，仅调整工作区说明的链接。
- `make_delivery.py.txt` 仅供核查当次人工复核逻辑。它含有本次运行特有的结论和覆盖归档的操作，个人路径已替换，不能直接用于其他实验。禁用组第 50 轮的旧检查误把写入内容算作读取，应以当轮成功的 read 或 bash 调用为准。
