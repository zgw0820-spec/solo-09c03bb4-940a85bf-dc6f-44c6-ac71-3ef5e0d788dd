"""TSStore - 无外部数据库的本地时序存储（指标 + 归一标签 + 毫秒时间戳）。

模块划分:
  model     序列身份归一、标签匹配器
  codec     WAL / 段文件的二进制帧编解码（带 CRC）
  recovery  异常盘面扫描、尾截断、残件清理、事务重放
  fixture   可重复的异常盘面生成器
  engine    MVCC 内存状态、原子批写、序号墓碑、只读快照、压实
  api       基于 stdlib http.server 的 JSON HTTP 服务
  cli       命令行: serve / init / fixture / recover / state
"""

__version__ = "1.0.0"
SCHEMA_VERSION = 1
