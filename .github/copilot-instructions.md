# Copilot Instructions

## Project Guidelines
- 用户希望在讨论并发/生命周期状态时，明确区分标志位在函数开始设置和在成功完成后恢复的时机。
- 当类中存在名为 `Buffer` 的属性时，避免在同一类中直接使用不限定的 `Buffer.BlockCopy`；应使用完全限定名 `System.Buffer.BlockCopy` 或重命名属性以防名称冲突。