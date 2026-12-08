# Slack 单 DM 代聊 shim

适用于同一 Slack 工作区内两个测试账号的单聊。需要 POSIX 系统和 Python 3.9+，仅使用标准库。协议见 [Ginno 代聊 shim 开发手册](https://github.com/robscc/ginno/blob/main/docs/delegated-chat-shim.md)。

## 离线验证

从工作树根目录执行。用例通过虚构账号和 fake API 检查协议、入站重放和写请求次数。

```bash
python3 test_slack_shim.py -v
ruff check .
```

## 在 Ginno 中安装

使用支持[代聊连接器 v1](https://github.com/robscc/ginno/blob/main/docs/delegated-connectors.md)的 Ginno。将包含 `ginno-connector.json` 的仓库 HTTPS Git 地址填入代聊插件管理页，确认安装。Ginno 拉取仓库默认分支并固定提交，然后运行 `--ginno-probe` 检查协议。安装阶段无需 Slack 凭据或连接 Slack。

安装完成后填入 Slack 工作区 ID、令牌所属账号 ID、对方账号 ID 和已有单聊 ID。两个显示名可选。将 Slack User OAuth Token 填入令牌字段。所需权限见下文的独立运行配置。选择「测试连接」后，Ginno 核对授权账号、指定单聊身份以及历史读取权限。测试通过后保存，再到委托窗口核对绑定。默认逐条确认。启用自动档仍需在委托中选择自动回复，并人工确认首条外发。

Ginno 使用 `python3 -I -S -B <入口>` 启动以下模式，将 JSON Lines 请求写入 stdin，从 stdout 读取协议帧。

| 参数 | 行为 |
|---|---|
| `--ginno-probe` | 只接受 `hello`，核对协议版本并声明清单中的自动回复能力。 |
| `--ginno-check --config <路径> --secrets <路径> --data-dir <路径>` | 只接受 `hello`、`bindings.list`、`sync.head`。验证 Slack 授权、单聊和历史，使用进程内台账。 |
| `--ginno-run --config <路径> --secrets <路径> --data-dir <路径>` | 运行完整协议，将游标及投递台账保存在数据目录的 `slack-dm.sqlite3`。 |

宿主传入绝对路径。配置文件形如 `{"mode":"review","values":{"team":"TTEST","account":"UOWNER","peer":"UPEER","dm":"DTEST"}}`，可选显示名字段是 `account_label` 和 `peer_label`。凭据放在独立 JSON 对象的 `token` 字段中。两份文件由当前用户独占，权限为 `0600` 或 `0400`。正式运行的数据目录须由宿主预先创建。`review` 使用逐条确认。`auto` 在握手时验证账号及单聊，再向宿主声明自动回复能力。两种模式按同一组 Slack ID 计算绑定标识。

从本机 Git 提交验证安装握手时，可克隆包含插件清单的分支并在克隆目录执行下列命令。输出应为 `ok: true`、`version: 1`，且 `capabilities.auto_reply_cursor` 为 `true`。

```bash
printf '%s\n' '{"type":"request","id":"probe","method":"hello","params":{"versions":[1]}}' |
  python3 -I -S -B slack_shim.py --ginno-probe
```

## 独立运行及两个测试账号的联调配置

1. 记录工作区 `T…`、账号 A 的 `U…` 或 `W…`、账号 B 的 `U…` 或 `W…`，以及这两个账号已存在的 `D…` 单聊 ID。使用 A 的 Slack User OAuth Token（`xoxp-…`）。需具备 `im:read`、`im:history` 和 `chat:write` 权限，分别用于 `conversations.info`、`conversations.history` 和 `chat.postMessage`。账号由 `auth.test` 核对。
2. 通过本机安全的编辑器把凭据保存为仅当前用户可读的文件（`0600` 或 `0400`），单行写入令牌。凭据文件和 SQLite 台账分别放到当前用户专用目录（目录权限 `0700`）。命令参数只传文件路径。SQLite 台账包含会话正文，联调重启时复用同一个台账。
3. 在隔离测试 Runtime 的 `$GINNO_HOME/delegated-chat-shims.json` 写入下例，替换绝对路径及四个 Slack ID，再启动该 Runtime。`command` 使用系统可用的 Python 绝对路径。`--db` 的父目录须已存在。

```json
{
  "instances": [
    {
      "instance_id": "slack-dm-test",
      "command": "/usr/bin/python3",
      "args": [
        "/absolute/path/to/ginno-slack-shim/slack_shim.py",
        "--team", "TTEST", "--account", "UOWNER", "--peer", "UPEER", "--dm", "DTEST",
        "--account-label", "测试账号 A", "--peer-label", "测试账号 B",
        "--token-file", "/absolute/private/path/slack-user-token",
        "--db", "/absolute/private/path/slack-dm-test.sqlite3",
        "--poll-seconds", "10"
      ]
    }
  ]
}
```

也可直接执行 `python3 /absolute/path/to/ginno-slack-shim/slack_shim.py --help` 获取参数。独立启动使用相同参数，从 stdin 读协议 JSON Lines，向 stdout 写响应与事件。`hello` 只协商协议。`bindings.list` 会在线核对账号及单聊。

在委托窗口核对唯一显示的绑定，确认首句，再从 B 端向 A 发一条纯文本。收到来信后确认一次草稿，在 B 端核查该回复及条数。重启测试 Runtime 后继续使用原台账，并检查本地补读。首读以 Slack 当时最新消息建立起点。启动前的历史用于锚定同步。

## 可选模式：首条人工确认，后续自动回复

默认每条回复都要人工确认。要给上例中唯一的 DM 开启自动回复资格，在隔离 Runtime 的该 shim 实例 `args` 数组中追加 `"--allow-auto-replies"` 并重启。启用后续自动回复需要支持 `auto_reply_cursor` 的 Ginno 宿主。随后在创建委托或委托设置中选择「后续自动发送」。确认首句并收到已发送回执后，符合委托范围的新来信可触发自动回复。来自主会话的私下跟进、人工核实未发送后重拟等原有复核流程仍需确认。选择「逐条确认」或移除该启动参数后重启，可恢复逐条确认。旧版宿主仍显示逐条确认。

## 在隔离联调中使用真实模型

离线宿主测试使用预设回复的测试 driver。普通 Runtime 会从委托所属主会话选择 provider、模型和思考档，缺省值由该 Runtime 的 provider 设置解析。若以后需要用真实模型验收，在隔离 `$GINNO_HOME` 的模型设置里配置获准的 provider，在普通本地主会话选中该模型，再从该会话发起委托。若沿用打包 UI 测试的本地 OpenAI-compatible stub，用隔离设置里的实际 provider 取代其 `127.0.0.1` 测试端点，并给测试会话选中目标模型。模型会处理委托范围及提供给它的私有上下文。可先使用确认档检查首句和后续草稿，再单独启用自动档做验收。

## 首版边界

- 支持顶层纯文本消息。线程回复、编辑、删除、富内容和输入提示超出协议映射范围。遇到锚点丢失、补读超过 10 页或无法安全映射的新记录时，返回 `GAP`。后台发现缺口时断开连接，由宿主重连并在 `sync.open` 看到错误。Slack 删除发生在两次轮询之间且历史中已无痕迹时，轮询无法发现它。
- 发送前重新检查账号、单聊和历史，要求人工确认携带的 `approved_cursor` 或委托自动回复携带的 `auto_reply_cursor` 同时等于当前持久游标和宿主的连续 ACK。旧稿被拒绝时可按最新来信重新拟稿。Slack 读取历史和提交消息分两次调用，B 在这两个调用之间发来的消息仍可能与回复交错。
- `send.lookup` 查询本地台账。Slack 若明确返回当前 DM 和消息 `ts`，shim 同一事务保存接受状态和回执。断线、异常响应或崩溃形成的 `unknown` 需要人工核对。重复同键只读台账。代发回声按已确认的 `ts` 关联，其他本人消息标记为 `self_unknown`。
- 需要能直接通过 DNS 和 HTTPS 访问 `slack.com`。网络和 Slack 限额由联调环境决定。`--poll-seconds` 可按轮询配额调为 1–300 秒，发送前仍需额外读取历史。若某应用的 `conversations.history` 配额只有每分钟一次，短间隔的打开、轮询和确认可能触发限流，shim 会阻止未完成新鲜度校验的写入。
