# 内置异常盘面 `abnormal-disk/`

这是由 `tsstore.fixture.build_fixture` 以固定种子（20261210）和固定字节布局
生成的**原始异常盘面**，可直接用于恢复演练；也可以随时用命令重新生成：

```bash
python3 -m tsstore.cli fixture --out ./fixtures/abnormal-disk --force
```

## 直接恢复这份盘面

```bash
# 建议先复制一份再恢复，保持本目录原始异常态
cp -r fixtures/abnormal-disk /tmp/abnormal-disk
python3 -m tsstore.cli recover --data-dir /tmp/abnormal-disk --json

# 或直接恢复本目录（恢复是幂等的，可重复执行）
python3 -m tsstore.cli recover --data-dir fixtures/abnormal-disk

# 恢复后起服务核验
python3 -m tsstore.cli serve --data-dir fixtures/abnormal-disk --port 8081
curl -s -X POST http://127.0.0.1:8081/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"from":-1000000000000,"to":1000000000000,"limit":10000}'
```

## 盘面中的异常与期望

详见同目录 `FIXTURE.json`（机器可读期望清单）。摘要：

| 异常 | 位置 | 恢复行为 |
| --- | --- | --- |
| WAL 尾半写帧 + 垃圾字节 | `wal/wal.log`，截断偏移 `1337` | 截断到 1337，截除 51 字节，报告 `truncate_offset` |
| 交错未提交 | tx=10（2 条记录，与 tx=11 穿插）、tx=21（1 条）、tx=20（仅 BEGIN + 半写 SAMPLE） | 丢弃事务 `{10,20,21}`，脏值 999/888/777/42 不生效 |
| 乱序提交 | WAL 内 COMMIT seq 文件序 `1,2,4,3`（tx=12 seq=3 在 tx=11 seq=4 之后） | 全部接受，重放按 seq 排序 |
| 压实临时残件 | `segments/tmp/compact-deadbeef.dat.tmp`、`segments/compact-residual-000002.tmp`、`meta/state.json.tmp` | 全部清除并列入 `removed_residuals` |
| 合法已封段 | `segments/seg-000001-fixture.dat`（tx=30 seq=6 写、tx=31 seq=7 墓碑） | 合并保留 |

恢复后头视图：6 条可见样本、3 个存活序列；`max_seq=7`，新写入序号从 8 开始；
第二次恢复不再截断/清残，事务集合与数据完全一致。
