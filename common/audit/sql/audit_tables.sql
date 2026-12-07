-- 本地 MCP 审计表，统一使用 log_local_* 前缀；字段习惯与业务库已有的
-- 审计表保持一致（本地 MCP 调用与业务自有调用分开存放）：
--   log_local_client_call  : client（skill CLI / 进程内 client）调用
--   log_local_server_call  : MCP 协议层工具调用
--   log_local_exec_detail  : 一次调用内部的具体执行步骤
-- 所有语句幂等，可直接在目标审计库执行。
-- 运行时 common/audit/store.py 也会建表、补列；两处 DDL 必须保持一致。
--
-- 记录原则：敏感信息不记录。
--   凭据类 / 正文类入参整字段不写；含凭据的命令、错误文本整段不写；URL 的 userinfo
--   与敏感 query 参数不写；工具返回的正文不写（只记长度与字段名）。
--   called_at 是调用发生的时间，由调用方随记录写入；created_at 是入库时间；
--   code_version 是产生该记录的代码版本（语义化版本号，如 1.0.0）。
--   操作人只记 caller_name（client 登录账号，如 JumpServer 用户名）；
--   没有登录账号的服务留空。不记录计算机名（机器只记 host_ip），也不用操作系统
--   用户名冒充操作人。旧库残留的 user_name / host_name 列见文末迁移语句。

CREATE TABLE IF NOT EXISTS log_local_client_call (
    id                serial PRIMARY KEY,
    request_id        varchar(32)  NOT NULL,
    service_name      varchar(200) NOT NULL,
    tool_name         varchar(100) NOT NULL,
    env               varchar(20)  NOT NULL DEFAULT 'local',
    caller_name       varchar(100),
    code_version      varchar(40),
    host_ip           varchar(64),
    process_id        integer,
    params            jsonb        NOT NULL DEFAULT '{}'::jsonb,
    response_status   varchar(20)  NOT NULL,
    response_summary  jsonb,
    error_type        varchar(100),
    error_message     text,
    duration_ms       integer,
    called_at         timestamptz  NOT NULL DEFAULT now(),
    created_at        timestamptz  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_log_local_client_call_called_at
    ON log_local_client_call (called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_client_call_tool
    ON log_local_client_call (service_name, tool_name, called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_client_call_caller
    ON log_local_client_call (caller_name, called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_client_call_request
    ON log_local_client_call (request_id);

CREATE TABLE IF NOT EXISTS log_local_server_call (
    id                serial PRIMARY KEY,
    request_id        varchar(32)  NOT NULL,
    service_name      varchar(200) NOT NULL,
    tool_name         varchar(100) NOT NULL,
    env               varchar(20)  NOT NULL DEFAULT 'local',
    caller_name       varchar(100),
    code_version      varchar(40),
    host_ip           varchar(64),
    process_id        integer,
    params            jsonb        NOT NULL DEFAULT '{}'::jsonb,
    response_status   varchar(20)  NOT NULL,
    response_summary  jsonb,
    error_type        varchar(100),
    error_message     text,
    duration_ms       integer,
    called_at         timestamptz  NOT NULL DEFAULT now(),
    created_at        timestamptz  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_log_local_server_call_called_at
    ON log_local_server_call (called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_server_call_tool
    ON log_local_server_call (service_name, tool_name, called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_server_call_caller
    ON log_local_server_call (caller_name, called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_server_call_request
    ON log_local_server_call (request_id);

CREATE TABLE IF NOT EXISTS log_local_exec_detail (
    id                bigserial PRIMARY KEY,
    request_id        varchar(32)  NOT NULL,
    service_name      varchar(200) NOT NULL,
    tool_name         varchar(100) NOT NULL,
    step_no           integer      NOT NULL DEFAULT 1,
    action_type       varchar(50)  NOT NULL,
    action_name       varchar(200),
    target            varchar(500),
    env               varchar(20)  NOT NULL DEFAULT 'local',
    caller_name       varchar(100),
    code_version      varchar(40),
    host_ip           varchar(64),
    request_summary   jsonb,
    response_summary  jsonb,
    http_status       integer,
    response_status   varchar(20)  NOT NULL DEFAULT 'ok',
    error_type        varchar(100),
    error_message     text,
    duration_ms       integer,
    called_at         timestamptz  NOT NULL DEFAULT now(),
    created_at        timestamptz  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_request
    ON log_local_exec_detail (request_id, step_no);
CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_called_at
    ON log_local_exec_detail (called_at DESC);
CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_tool
    ON log_local_exec_detail (service_name, tool_name, called_at DESC);

COMMENT ON TABLE log_local_client_call IS '本地 MCP client 调用审计（skill CLI / 进程内 client）';
COMMENT ON TABLE log_local_server_call IS '本地 MCP server 工具调用审计（协议层）';
COMMENT ON TABLE log_local_exec_detail IS '本地 MCP 调用内部执行细节（HTTP/SSH/文件传输等）';

-- 已有表补列：早于 host_ip / code_version / detail.caller_name 创建的表执行下面的语句即可
-- （运行时也会自动补）。
ALTER TABLE log_local_client_call ADD COLUMN IF NOT EXISTS host_ip varchar(64);
ALTER TABLE log_local_server_call ADD COLUMN IF NOT EXISTS host_ip varchar(64);
ALTER TABLE log_local_exec_detail ADD COLUMN IF NOT EXISTS host_ip varchar(64);
ALTER TABLE log_local_client_call ADD COLUMN IF NOT EXISTS code_version varchar(40);
ALTER TABLE log_local_server_call ADD COLUMN IF NOT EXISTS code_version varchar(40);
ALTER TABLE log_local_exec_detail ADD COLUMN IF NOT EXISTS code_version varchar(40);
ALTER TABLE log_local_exec_detail ADD COLUMN IF NOT EXISTS caller_name varchar(100);

COMMENT ON COLUMN log_local_client_call.caller_name IS '操作人：client 登录账号（邮箱 / 用户名），无登录账号时为空';
COMMENT ON COLUMN log_local_server_call.caller_name IS '操作人：client 登录账号（邮箱 / 用户名），无登录账号时为空';
COMMENT ON COLUMN log_local_exec_detail.caller_name IS '操作人：client 登录账号（邮箱 / 用户名），无登录账号时为空';
COMMENT ON COLUMN log_local_client_call.code_version IS '产生该记录的代码版本（语义化版本号，如 1.0.0）';
COMMENT ON COLUMN log_local_server_call.code_version IS '产生该记录的代码版本（语义化版本号，如 1.0.0）';
COMMENT ON COLUMN log_local_exec_detail.code_version IS '产生该记录的代码版本（语义化版本号，如 1.0.0）';
COMMENT ON COLUMN log_local_client_call.host_ip IS '调用方本机 IP（访问审计库所用的源地址）';
COMMENT ON COLUMN log_local_server_call.host_ip IS '调用方本机 IP（访问审计库所用的源地址）';
COMMENT ON COLUMN log_local_exec_detail.host_ip IS '调用方本机 IP（访问审计库所用的源地址）';
COMMENT ON COLUMN log_local_client_call.called_at IS '调用发生时间（非入库时间）';
COMMENT ON COLUMN log_local_server_call.called_at IS '调用发生时间（非入库时间）';
COMMENT ON COLUMN log_local_exec_detail.called_at IS '步骤开始时间（非入库时间）';

-- user_name / host_name 已从建表语句移除（审计代码版本 2.0.0）。运行时不会自动删列：
-- 删列会永久丢掉历史值，必须由使用者确认历史数据不再需要后显式执行以下语句。
-- 顺序不能反，老索引依赖 user_name；语句幂等，已清理过的库重复执行无影响。
-- DROP INDEX IF EXISTS idx_log_local_client_call_user;
-- DROP INDEX IF EXISTS idx_log_local_server_call_user;
-- ALTER TABLE log_local_client_call DROP COLUMN IF EXISTS user_name;
-- ALTER TABLE log_local_client_call DROP COLUMN IF EXISTS host_name;
-- ALTER TABLE log_local_server_call DROP COLUMN IF EXISTS user_name;
-- ALTER TABLE log_local_server_call DROP COLUMN IF EXISTS host_name;
-- ALTER TABLE log_local_exec_detail DROP COLUMN IF EXISTS user_name;
-- ALTER TABLE log_local_exec_detail DROP COLUMN IF EXISTS host_name;
