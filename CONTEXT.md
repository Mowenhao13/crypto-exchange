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

## Ingress Ring

Stage 1 前的有界 MPSC 队列。多个提交者按 slot 预留顺序入队，只有 Stage 1
consumer 负责 drain 和定序；队列满载会在定序前快速失败。

## Batch Byte Watermark

Stage 2 合并 WAL commit batch 时，除记录数外用于触发的命令编码字节软上限。
它限制连续写缓冲的规模，但不替代 `fdatasync` 和 WAL segment 约束。
