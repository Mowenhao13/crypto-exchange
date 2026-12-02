# Context

## Sequencer

交易所中为命令建立唯一顺序的组件。它为已准入命令分配权威接受时间，并保证 WAL
顺序与定序顺序一致。

## Admission

请求进入 Sequencer 有界处理容量的决策点。准入失败不会产生 durable command。

## Sequencing Point

命令获得权威接受时间并成为不可撤销已定序命令的时刻。此后调用方取消等待不代表
命令被撤销。

## Submission Completion

`Submit` 向调用方返回成功的时刻。本项目要求此时命令已经 durable，且目标 market
已经完成应用。

## Commit Batch

一次 WAL 持久化中共同写入并同步的一组命令。Commit batch 可以由多个定序批次合并。

## In-flight Request

已经通过 admission、尚未收到最终完成结果的请求。该数量受硬上限保护。
