"""verify 脚本的公共环境设置：默认不碰外网。**import 之后调 `harden()`。**

## 为什么收成一处

之前 `m16` / `m19` / `m21` 各自写了「强制 mock」，结果**只关了生成、漏了判定** ——
`m19` 一次跑 80 次真实判定调用，而它测的是「评测 runner 算得对不对」，
根本不需要模型参与。散在各处的开关必然漏，所以收到这里。

## 三件事

  ① 生成强制 mock —— 断言依赖确定性文本，真模型的答案每次不同，
     断言就今天绿明天红，那等于没有断言。
  ② 判定关掉 —— verify 测机制，不测「模型今天心情」。
  ③ embedding 走夹具 record —— 有就复用、没有就录一次，之后零网络。

③ 用 record 而不是 replay：verify 里有大量探针文本（「E-1042 是什么错误」
这类），不一定在金标集里，replay 会直接 miss 挂掉。record 自愈，
第一次跑完就齐了。

## 但有两类脚本必须走 live

`m15` / `m17` 测的是「同一段文本编两次，向量是否在容差内一致」。
走夹具的话两次读到**同一个文件**，余弦恒等于 1.0 —— 断言必然过，
但它什么都没验证，只是把一个恒真式写成了绿灯。
所以它们传 `embedding="live"`：真调云端、不读不写。
这正是「永远绿的断言」和「永远红的断言」是同一类问题的原因。

## 想验真模型路径

`CONTEXTA_VERIFY_REAL_LLM=1 make verify-eval`（会真花钱、真变慢，按需）。
"""

from __future__ import annotations

import os


def harden(embedding: str = "record") -> None:
    """把环境调成「测试该有的样子」。幂等。

    `embedding`: `record`（有就复用，默认）| `live`（测编码确定性时必须）。
    """
    if os.environ.get("CONTEXTA_VERIFY_REAL_LLM") == "1":
        return

    # **不能写 setdefault。** `make verify-*` 走 WITH_ENV，已经把 .env 里的
    # `CONTEXTA_LLM_PROVIDER=deepseek` 导出成真实环境变量了 —— setdefault
    # 看到「已存在」就不动，于是「强制 mock」静默失效。这是坑 95
    # 「参数被接受但没生效」的同一个形态，当时就是这么漏掉判定那一半的。
    os.environ["CONTEXTA_LLM_PROVIDER"] = "mock"
    os.environ["CONTEXTA_JUDGE_PROVIDER"] = ""

    # mode 反过来：.env 里没有它，所以用 `if not` 让外部能覆盖。
    if not os.environ.get("CONTEXTA_LLM_MODE"):
        os.environ["CONTEXTA_LLM_MODE"] = embedding
