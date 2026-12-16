"""M6 DoD：多源。

要证的不是「又接了一个源」，而是那句被反复说的话**到底成不成立**：

    加一个源，只改 `sources/*.yaml`，不动一行代码。

这句话如果只是口号，第二个源一接就会露馅。所以这里逐条钉：

  ① 两个源真的共存在同一张 raw 表里，互不覆盖；
  ② 水位按源隔离——接 A 不会推动 B 的游标，重跑 A 也不会让 B 跳过；
  ③ 缺省策略按源生效（apac=zh / emea=en），不是代码里写死的；
  ④ **跨源同内容不互相吃掉**（回归）——这一条是加源时真踩出来的 bug；
  ⑤ 下游 SQL 里没有任何一个源的名字，所以新源进来不用改模型；
  ⑥ bronze / silver 自动包含新源，口径跟 raw 对得上。

④ 的来历值得单独说，因为它是这次唯一真正丢数据的 bug：

    asset_id = doc_<sha256[:16]> 是**内容指纹**（契约规定的语义），
    两个源提供同一份文件时，算出来的 asset_id 完全一样 —— 这符合契约，不是错。
    但 bronze 原来按 `PARTITION BY asset_id` 去重，等于**跨源合并**：
    raw 里 2 行，bronze 里只剩 1 行（后接入的那个源把先接入的顶掉了），
    那份文档从 bronze 和 silver 里凭空消失。
    修法是把分区键改成 (source_id, asset_id)：每个源内部对内容去重，跨源各算各的。

    这个 bug 的恶劣之处在于**它不报错**。单源时期永远碰不到，加第二个源以后
    也只有在「两个源恰好提供同一份文件」时才发作——真实环境里这太常见了
    （法务文档、标准合同模板、公共数据集，多个业务方各存一份）。
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import fetch, registry, run as runner  # noqa: E402
from ingest.registry import load as load_spec  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

RAW = "iceberg.raw.doc_asset"
BRONZE = "iceberg.bronze.doc_asset"
SILVER = "iceberg.silver.doc_object"

# 用两个业务源做对比：它们的 defaults 不一样，正好验「按源生效」。
SOURCE_A = "seed_s3_apac"
SOURCE_B = "seed_s3_emea"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    p = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    return p.returncode, (p.stdout.strip() if p.returncode == 0 else (p.stderr or p.stdout).strip())


def scalar(sql: str) -> str | None:
    rc, out = trino(sql)
    return out.splitlines()[0].strip() if rc == 0 and out else None


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    cmd = [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts", *args]
    p = subprocess.run(cmd, cwd=TRANSFORMS, capture_output=True, text=True, timeout=900)
    return p.returncode, (p.stdout + p.stderr)


def rebuild_downstream() -> tuple[int, str]:
    """和 Makefile 的 transform 同两步：先应用模型变更，再强制重算。

    少跑第一步的话，改动过的 SQL 会被静默忽略（带 --restate-model 的 plan 不做模型 diff），
    看起来跑了、其实还是旧 snapshot —— 这个坑今天已经骗过一次了。
    """
    rc1, out1 = apply_sqlmesh()
    if rc1 != 0:
        return rc1, out1
    rc2, out2 = apply_sqlmesh("--restate-model", "bronze.doc_asset")
    return rc2, out1 + out2


def put_identical_object(key_suffix: str, body: bytes) -> list[str]:
    """把**完全相同的字节**分别塞进两个源的目录，返回两条 object_uri。

    这是 ④ 的核心手段：同内容 → 同一个 asset_id → 考验 bronze 的去重粒度。
    """
    meta = {
        "owner": "data-platform@contexta",
        "title": quote("跨源同内容 DoD 探针", safe=""),
    }
    fs = fetch.client()
    uris: list[str] = []
    for sid in (SOURCE_A, SOURCE_B):
        spec = load_spec(sid)
        key = f"{spec.root}{key_suffix}"
        # lang / pii 不写进元数据，让它走各源自己的 defaults —— 顺带再验一次 ③
        fs.pipe(key, body, ContentType="application/pdf", Metadata=meta)
        uris.append(f"s3://{key}")
    return uris


def drop_objects(uris: list[str]) -> None:
    fs = fetch.client()
    for uri in uris:
        key = uri[len("s3://"):]
        try:
            fs.rm(key)
        except Exception:  # noqa: BLE001 - 清理失败不该盖住真正的断言结果
            pass


def main() -> int:
    stamp = datetime.now(timezone.utc).strftime("%H%M%S")
    sources = registry.list_sources()

    # ---------- ① 多源共存 ----------
    print("① 多个源共存于同一张 raw 表")
    check("注册表里至少两个业务源", len(sources) >= 2, f"实际 {sources}")

    pairs = [line.strip() for line in trino(f"SELECT DISTINCT source_id FROM {RAW}")[1].splitlines()
             if line.strip()]
    check(
        "raw 里两个业务源都有数据（互不覆盖）",
        {SOURCE_A, SOURCE_B}.issubset(set(pairs)),
        f"raw 里现有源 = {sorted(pairs)}",
    )

    counts = {
        sid: scalar(f"SELECT count(*) FROM {RAW} WHERE source_id = '{sid}'") or "0"
        for sid in (SOURCE_A, SOURCE_B)
    }
    check("两个源各自都有行", all(int(v) > 0 for v in counts.values()), f"{counts}")

    # ---------- ② 水位按源隔离 ----------
    print("\n② 水位按源隔离（接 A 不动 B）")

    # 水位在 PG 里，Trino 读不到 ops schema，所以用 psql 直查
    def pg(sql: str) -> str:
        pg_container = f"{os.environ.get('CTX_CONTAINER_PREFIX', 'ctx')}-postgres"
        p = subprocess.run(
            ["docker", "exec", pg_container, "psql", "-U", "contexta", "-d", "contexta",
             "-tAc", sql],
            capture_output=True, text=True, timeout=60,
        )
        return p.stdout.strip()

    state_a = pg(f"SELECT last_batch_id FROM ops.ingest_state WHERE source_id='{SOURCE_A}'")
    state_b = pg(f"SELECT last_batch_id FROM ops.ingest_state WHERE source_id='{SOURCE_B}'")
    check("两个源各有独立的水位行", bool(state_a) and bool(state_b), f"A={state_a} / B={state_b}")

    # 别断言「两条 last_batch_id 不同」—— 批次号是按分钟生成的，两个源在同一分钟
    # 各接一次就会撞成同一个值，那是正常的，不是共用一条。要验隔离，看下面那条。
    rows_per_source = pg(
        "SELECT count(*) FROM (SELECT source_id FROM ops.ingest_state "
        f"WHERE source_id IN ('{SOURCE_A}','{SOURCE_B}') GROUP BY source_id) t"
    )
    check("水位表里每个源恰好一行（主键是 source_id，不是共用）", rows_per_source == "2",
          f"实际 {rows_per_source} 行")

    # 真跑一次 B 的接入，看 A 的水位有没有被带跑
    before_a = state_a
    rc = runner.run(SOURCE_B, ignore_cursor=True, quiet=True)
    after_a = pg(f"SELECT last_batch_id FROM ops.ingest_state WHERE source_id='{SOURCE_A}'")
    check("接入 B 之后 A 的水位纹丝不动", after_a == before_a, f"{before_a} → {after_a}")
    check("B 自己的接入成功", rc == 0, f"退出码 {rc}")

    # ---------- ③ 缺省策略按源生效 ----------
    print("\n③ 缺省策略从各源的 YAML 派生，不是代码写死")
    spec_a, spec_b = load_spec(SOURCE_A), load_spec(SOURCE_B)
    check(
        "两个源的 defaults 确实不同（否则这条验了个寂寞）",
        spec_a.defaults.get("lang") != spec_b.defaults.get("lang"),
        f"A={spec_a.defaults} / B={spec_b.defaults}",
    )
    got = {
        sid: sorted({line.strip() for line in trino(
            f"SELECT DISTINCT lang FROM {BRONZE} WHERE source_id='{sid}'")[1].splitlines()
            if line.strip()})
        for sid in (SOURCE_A, SOURCE_B)
    }
    lang_a, lang_b = spec_a.defaults.get("lang"), spec_b.defaults.get("lang")
    check(
        "bronze 里 A 的语言 = A 的 defaults",
        lang_a is not None and got[SOURCE_A] == [lang_a],
        f"期望 {[lang_a]} / 实际 {got[SOURCE_A]}",
    )
    check(
        "bronze 里 B 的语言 = B 的 defaults（不是被 A 带成 zh）",
        lang_b is not None and got[SOURCE_B] == [lang_b],
        f"期望 {[lang_b]} / 实际 {got[SOURCE_B]}",
    )

    # ---------- ④ 跨源同内容不互相吃掉（回归） ----------
    print("\n④ 跨源同内容：两个源都在，谁都不许吃掉谁")
    # 内容必须每跑一次都不同，否则指纹去重会让第二次跑出 0 行 —— 断言就变成空转。
    body = f"%PDF-1.4\n% cross-source identical probe {stamp}\n%%EOF\n".encode()
    uris = put_identical_object(f"collision_{stamp}.pdf", body)
    print(f"        造了同字节对象 2 份：{uris}")

    try:
        rc_a = runner.run(SOURCE_A, ignore_cursor=True, quiet=True)
        rc_b = runner.run(SOURCE_B, ignore_cursor=True, quiet=True)
        check("两个源都接入成功", rc_a == 0 and rc_b == 0, f"A={rc_a} / B={rc_b}")

        in_raw = scalar(
            f"SELECT count(*) FROM {RAW} WHERE object_uri IN ('{uris[0]}', '{uris[1]}')"
        )
        check("raw 里是 2 行（(source_id, sha256) 幂等，跨源不去重）", in_raw == "2", f"实际 {in_raw}")

        rc, out = rebuild_downstream()
        if not check("下游重算成功", rc == 0, out[-800:] if rc else ""):
            print("        [FATAL] 重算失败，后续断言失去意义")
            drop_objects(uris)
            return 5

        in_bronze = scalar(
            f"SELECT count(*) FROM {BRONZE} WHERE object_uri IN ('{uris[0]}', '{uris[1]}')"
        )
        check(
            "bronze 里也是 2 行 —— 回归钉子：按 asset_id 单列去重会让这里只剩 1 行",
            in_bronze == "2",
            f"实际 {in_bronze}；若为 1，说明 PARTITION BY 丢了 source_id",
        )

        both_sources = scalar(
            f"SELECT count(DISTINCT source_id) FROM {BRONZE} "
            f"WHERE object_uri IN ('{uris[0]}', '{uris[1]}')"
        )
        check("这 2 行分别属于两个不同的源", both_sources == "2", f"实际 {both_sources} 个源")

        in_silver = scalar(
            f"SELECT count(*) FROM {SILVER} WHERE object_uri IN ('{uris[0]}', '{uris[1]}')"
        )
        check("silver 里同样是 2 个对象", in_silver == "2", f"实际 {in_silver}")
    finally:
        drop_objects(uris)
        print(f"        已删除探针对象 {len(uris)} 个（raw 里的行不动 —— 数据侧只增）")

    # ---------- ⑤ 下游 SQL 里没有源名 ----------
    print("\n⑤ 模型 SQL 里没有任何一个源的名字（所以加源不用改模型）")
    sql_files = sorted((TRANSFORMS / "models").rglob("*.sql"))
    check("找到了模型文件", len(sql_files) > 0, f"{[f.name for f in sql_files]}")
    offenders: list[str] = []
    for f in sql_files:
        text = f.read_text()
        for sid in sources:
            if sid in text:
                offenders.append(f"{f.name} 里出现 {sid}")
    check(
        "所有模型 SQL 都不含具体源名",
        not offenders,
        "；".join(offenders) if offenders else f"扫了 {len(sql_files)} 个文件，干净",
    )

    # ---------- ⑥ 下游自动包含新源 ----------
    print("\n⑥ bronze / silver 自动容纳新源，口径对得上")
    for sid in (SOURCE_A, SOURCE_B):
        b = scalar(f"SELECT count(DISTINCT object_uri) FROM {BRONZE} WHERE source_id='{sid}'")
        s = scalar(f"SELECT count(*) FROM {SILVER} WHERE source_id='{sid}'")
        check(f"{sid}：silver 对象数 = bronze 去重对象数", b == s, f"bronze={b} / silver={s}")

    # ---------- 结论 ----------
    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("多源成立：共存不覆盖、水位隔离、缺省按源、跨源同内容不互吃、下游无需改 SQL。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
