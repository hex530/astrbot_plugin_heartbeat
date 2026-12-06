# 心跳 · 主动回复 (astrbot_plugin_heartbeat)

> 作者：夕小柠
> 版本：1.6.0

一个轻量的主动回复插件。不是“固定定时器到点就发”，而是先形成“主动候选”，再过门槛，最后才让 AI 写内容。

## 现在的主动来源

默认只处理私聊订阅会话；群聊默认关闭。

- **提醒到点**：`[[提醒:...]]` 到期
- **闹钟到点**：模型写的 `（X分钟后）`
- **未说完的话题**：最近对话里出现“晚点/等下/回头/明天再说/等我”等未完成信号
- **太久没说话**：超过沉寂区间

第一版先做这四类；今天的事件/分享等来源后续再加。

## 自定闹钟

模型可以在回复里写 `（30分钟后）` 或 `（2小时后）` 给自己定闹钟，标记会被移除。

- 可以带备注：`（30分钟后：提醒她吃药）`，到点唤醒时会把备注一起给模型。
- 同一会话多个闹钟同时到点，会合并成一次唤醒和一条消息，不按个数重复叫模型。
- 闹钟也受平台掉线保护；掉线会自动顺延，恢复后补发。

## 门槛

- 免打扰时段
- 睡眠联动总线
- 每个会话每日上限 + 两个平台共享每日预算
- 同一来源冷却
- 连续未回降速；到上限暂停，等用户先说话
- 与上次主动内容太像就跳过
- 群聊默认关闭，只留配置开关

## 模型自己约下次

模型可以在回复最后写：

```text
[[NEXT:90]]
```

表示 90 分钟后再看。插件会夹在 30–360 分钟之间；不写就按默认沉寂区间。标记会被移除，不显示给用户。

## 未回降速

- 主动发一次，未回计数 +1
- 下次间隔乘 1.5，最多 3 倍
- 连续未回达到上限（默认 3）就暂停
- 用户一说话，计数清零、暂停解除、重新计时

## 掉线保护

到点前先看平台状态。QQ / 微信 / 当前订阅会话所在的平台全部掉线，或最近发送失败时，不唤醒模型，避免白花额度。

- **主动唤醒**：本轮跳过，隔 `offline_retry_minutes` 分钟再看；不会算进每日预算。
- **闹钟**：不丢，自动顺延到下次检查；连续顺延超过 `offline_max_retries` 次才放弃。
- **提醒**：同样顺延重试，不占用“发送失败重试”的次数。
- **恢复后**：平台重新上线会自动清掉旧的失败标记，顺延的闹钟/提醒下一次检查就发出去。
- **发送前**：选中的平台确定掉线时，先改发在线的一边；Agent Pipeline 已经发过的不再补发。
- **闹钟/提醒发出后**：重置心跳的下次唤醒时间，避免刚说完又马上主动找她。

## 统计

```text
/heartbeat 统计
```

看唤醒尝试、实际发送、跳过原因、共享预算拦截、来源冷却、重复跳过、NEXT 设置、闹钟/提醒/接话计数、发送失败等。

## 配置要点

- `basic_settings.subscribe_mode`：`manual` 只处理订阅列表；`auto` 说过话就纳入
- `basic_settings.idle_min_minutes` / `idle_max_minutes`：默认沉寂随机区间
- `basic_settings.quiet_hours`：免打扰时段，支持跨天
- `basic_settings.platform_online_check`：平台掉线时不唤醒，默认开启
- `basic_settings.offline_retry_minutes`：掉线后多久重试，默认 5 分钟
- `basic_settings.offline_max_retries`：连续掉线最多顺延几次，默认 12；0 为不限
- `proactive_settings.require_awake`：是否联动睡眠总线
- `proactive_settings.wake_prompts_silence` / `wake_prompts_unfinished`：两个提示词池
- `proactive_settings.shared_daily_limit`：两个平台共享每日主动预算
- `proactive_settings.max_unanswered`：连续未回暂停阈值
- `proactive_settings.same_source_cooldown_minutes`：同来源冷却
- `proactive_settings.group_proactive_enabled`：群聊主动，默认关闭

## 提示词池

主动唤醒不再只有一条固定模板，按来源分成两个池：

- `proactive_settings.wake_prompts_silence`：太久没说话
- `proactive_settings.wake_prompts_unfinished`：未说完的话题

每次从对应池里随机选一条，尽量不连续使用同一条。配置里留空会回退旧的 `wake_prompt`，再回退内置默认。

模板可用占位符：

```text
{now} {time_since} {last_user} {last_ai} {skip_token} {source_reason}
```

来源原因、`[[NEXT:...]]` 说明和平台掉线提示由插件自动追加，不用写进模板。

## 命令

- `/heartbeat`：查看状态
- `/heartbeat 统计`：查看累计统计
- `/heartbeat 提示词`：查看当前使用的提示词池、闹钟、提醒和接话模板
- `/heartbeat on`：订阅当前会话
- `/heartbeat off`：取消订阅

## 安装

把本目录放入 AstrBot 的 `data/plugins/` 下，重载插件即可。

## 更新记录

- **v1.6.0（2026-12-06）**：闹钟支持备注 `（30分钟后：提醒她吃药）`；同一会话多个闹钟同时到点合并成一次唤醒和一条消息；`alarm_prompt` 支持 `{note}` 占位符。
- **v1.5.0（2026-12-06）**：闹钟、提醒、主动唤醒和接话增加掉线保护，平台掉线时不再空跑模型；闹钟掉线自动顺延，成功发出后重置心跳节奏；清理文档里的参考思路说明。

## 主动发送的默认目标

主动消息需要指定发到哪个会话时，可在配置的「基础设置」里填写：

- `default_qq_umo`：QQ 私聊目标，形如 `平台ID:FriendMessage:QQ号`
- `default_wechat_umo`：微信私聊目标
- `platform_alias`：平台 ID 映射，逗号分隔，例如 `机器人ID=aiocqhttp`

留空时插件会按内置映射与最近活跃会话推断。

## 作者与反馈

- 作者：夕小柠
- QQ：123456789
- 插件群：720440381
