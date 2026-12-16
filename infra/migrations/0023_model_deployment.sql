-- 模型部署账本（ADR 0014）
--
-- 每次 ctx deploy（test / prod）追加一行：模型 SHA、manifest 版本、运行时镜像 digest、
-- plan digest、审批与 override 理由。`data-model` 的 test promotion 成功记录用同一张表
-- 做 prod 的 SHA 门禁 —— 不再依赖某台机器上的 JSONL 文件。

CREATE TABLE IF NOT EXISTS ops.model_deployment (
    deployment_id           text        PRIMARY KEY,
    environment             text        NOT NULL CHECK (environment IN ('test', 'prod')),
    model_repo              text        NOT NULL,
    model_ref               text        NOT NULL,
    model_sha               text        NOT NULL,
    manifest_schema_version integer     NOT NULL,
    runtime_image_digest    text        NOT NULL,
    plan_digest             text        NOT NULL,
    plan_only               boolean     NOT NULL DEFAULT false,
    status                  text        NOT NULL CHECK (status IN ('ok', 'failed')),
    exit_code               integer     NOT NULL,
    operator                text        NOT NULL,
    approved                boolean     NOT NULL DEFAULT false,
    override_reason         text,
    created_at              timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS model_deployment_env_sha_idx
    ON ops.model_deployment (environment, model_sha, status);

COMMENT ON TABLE ops.model_deployment IS
    '模型部署账本（ADR 0014）：每个 (model_sha, environment) 的发布记录；prod 门禁查 test 成功记录。';
COMMENT ON COLUMN ops.model_deployment.plan_digest IS
    'ctx deploy 捕获的 SQLMesh plan/apply 输出摘要（同一 model_sha 同一输出即同 digest）。';
