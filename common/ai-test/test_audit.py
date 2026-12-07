"""审计切面单元测试：取舍规则、调用记录、执行细节、写库降级。

测试使用内存 recorder 与假连接替换真实写库，不依赖 PostgreSQL 与外部环境。
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

import pytest
from mcp.server import MCPServer

from common import audit
from common.audit import store as audit_store
from common.audit.config import AuditConfig
from common.audit.sanitize import OMITTED, sanitize_text, sanitize_url, sanitize_value


class RecordingStore:
    """只把入队记录收在内存里，验证切面行为。"""

    def __init__(self):
        self.enabled = True
        self.config = AuditConfig(
            enabled=True, host="127.0.0.1", port=5432, dbname="audit", user="audit",
            password="", connect_timeout=1, default_env="local", max_details_per_call=200,
        )
        self.rows: list[tuple[str, dict]] = []

    def enqueue(self, table: str, row: dict) -> None:
        self.rows.append((table, row))

    def flush(self, timeout: float = 3.0) -> None:
        pass


@pytest.fixture
def store():
    recorder = RecordingStore()
    audit.set_store(recorder)
    try:
        yield recorder
    finally:
        audit.set_store(None)


def _rows(store: RecordingStore, table: str) -> list[dict]:
    return [row for name, row in store.rows if name == table]


# ---------------------------------------------------------------------------
# 取舍规则：敏感信息不记录，其余原样记录
# ---------------------------------------------------------------------------

# 每一条都带凭据：命令必须整段不记录，而不是擦掉密码后留下剩余部分。
SENSITIVE_COMMANDS = [
    "mysql -u root -p'P@ssw0rd' -e 'select 1'",
    "mysql -uroot -pP@ssw0rd -h db -e 'select 1'",
    "MYSQL_PWD=P@ssw0rd mysql -uroot -e 'select 1'",
    "redis-cli -h redis -a P@ssw0rd --no-auth-warning KEYS '*'",
    "sshpass -p P@ssw0rd ssh -o StrictHostKeyChecking=no root@192.0.2.1 'df -h'",
    "curl -u admin:P@ssw0rd http://nacos:8848/nacos/v1/cs/configs",
    "curl --user admin:P@ssw0rd https://x/api",
    "curl -H 'X-Auth-Token: abc123def' http://x/api",
    "curl -H 'Cookie: JSESSIONID=abc123def' http://x/api",
    "curl -H 'X-API-Key: abc123def' https://x/api",
    "curl -H 'X-Request-Sign: abc' https://x/api",
    "curl -H 'X-Session-Id: abc123def' https://x/api",
    "git clone https://oauth2:glpat-ABC123@gitlab.example.com/group/repo.git",
    "docker login -u admin -p P@ssw0rd registry.example.com",
    "echo 'pw' | docker login -u admin --password-stdin",
    "kubectl run x --image=y --env=DB_PASSWORD=P@ssw0rd",
    "kubectl create secret generic db --from-literal=pw=P@ssw0rd -n demo",
    "kubectl patch secret db -p '{\"data\":{\"password\":\"UEBzc3cwcmQ=\"}}'",
    "PGPASSWORD=P@ssw0rd pg_dump -U postgres db > dump.sql",
    "export AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI",
    "htpasswd -b /etc/nginx/htpasswd admin P@ssw0rd",
    "htpasswd -cb /etc/nginx/.htpasswd admin secretword",
    "echo P@ssw0rd | passwd --stdin root",
    "echo \"host:5432:db:user:P@ssw0rd\" > ~/.pgpass",
    "python -c \"import mysql.connector; c=mysql.connector.connect(host='h',user='u',password='P@ssw0rd')\"",
    "java -jar app.jar --spring.datasource.password=P@ssw0rd",
    "java -Dnacos.password=P@ssw0rd -jar app.jar",
    "cat > /tmp/a.sql <<'EOF'\nALTER USER 'root' IDENTIFIED BY 'P@ssw0rd';\nEOF",
    "wget --http-user=admin --http-password=P@ssw0rd http://x/f",
    "sftp -o User=root -o Password=P@ssw0rd host",
    "mongo --username admin --password P@ssw0rd --authenticationDatabase admin",
    "psql postgresql://postgres:P@ssw0rd@db:5432/mydb -c 'select 1'",
    "sqlplus scott/P@ssw0rd@orcl",
    "openssl req -new -key key.pem -passout pass:P@ssw0rd -out csr.csr",
    "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG aws s3 ls",
    "npm login --//registry.npmjs.org/:_authToken=NpmToken.abc123",
    "npm config set //registry.npmjs.org/:_authToken NpmToken.abc123",
    "ansible-vault encrypt --vault-password-file <(echo P@ssw0rd) secrets.yml",
    "export TOKEN='glpat-ABC123'",
    "export SSHPASS=P@ssw0rd; sshpass -e ssh host",
    "terraform plan -var 'db_password=P@ssw0rd'",
    "docker run -e MYSQL_ROOT_PASSWORD=P@ssw0rd mysql",
    "cat /opt/app/.env | grep MYSQL_ROOT_PASSWORD",
    "kubectl logs deploy/app | grep -i secret",
    # sudo -S 的各种变体
    "echo 'P@ssw0rd' | sudo -S -u www-data systemctl reload nginx",
    "echo P@ssw0rd | sudo -S id",
    "printf 'P@ssw0rd' | sudo -S id",
    "sudo -S systemctl restart app <<< 'P@ssw0rd'",
    "sudo -S -p '' id <<< 'P@ssw0rd'",
    "cat <<'EOF' | sudo -S id\nP@ssw0rd\nEOF",
    "(echo P@ssw0rd) | sudo -S id",
    # key 带引号或与值分开
    "curl -s -X POST http://nacos:8848/nacos/v1/auth/login -d '{\"username\":\"nacos\",\"password\":\"P@ssw0rd\"}'",
    "curl -X POST https://x/oauth2/token -d '{\"grant_type\":\"client_credentials\",\"client_secret\":\"S3cret\"}'",
    "echo '{\"password\":\"P@ssw0rd\"}' > /opt/app/config.json",
    # 嵌套在 sh -c / docker exec / ssh 里的命令
    "docker exec -it db mysql -uroot -p'P@ssw0rd'",
    "sh -c \"mysql -uroot -p'P@ssw0rd' -e 'select 1'\"",
    "ssh host \"redis-cli -a P@ssw0rd ping\"",
    "su - postgres -c \"PGPASSWORD='P@ssw0rd' psql -c 'select 1'\"",
    "ansible all -m shell -a \"mysql -uroot -p'P@ssw0rd -e 'select 1'\"",
    "helm upgrade app . --set mysql.rootPassword=P@ssw0rd",
    # 位置参数、短选项
    "zip -P P@ssw0rd a.zip dir",
    "unzip -P P@ssw0rd a.zip",
    "sqlcmd -S db -U sa -P P@ssw0rd",
    "ssh-keygen -t rsa -b 4096 -N P@ssw0rd -f key",
    "lftp -u admin,P@ssw0rd ftp.example.com",
    "smbclient //host/share -U admin%P@ssw0rd",
    "vault login hvsAbCdEf123456",
    "rabbitmqctl add_user app P@ssw0rd",
    "useradd -m -p '$6$abc$xyz' bob",
    "mysqldump -uroot -pP@ssw0rd db > dump.sql",
    "7z a -pP@ssw0rd a.7z dir",
    "oc login https://x -u admin -p P@ssw0rd",
    "redis-cli -u redis://:P@ssw0rd@redis:6379 ping",
    "mysql -p\"${DB_PASSWORD:-realpw}\" -e 'select 1'",
    # 没有任何上下文线索、只能靠取值形态识别的口令
    "echo 'Secret123' > /root/.pwd",
    "echo 'Admin@123' > /root/.pwd",
    "echo Qwer1234 > /root/.pwd",
    "INSERT INTO config VALUES ('db_pass', 'P@ssw0rd');",
    "curl -X POST http://x/login -d 'username=admin&passwd=P@ssw0rd'",
    "Authorization: Basic YWRtaW46UDBzc3cwcmQ=",
    "curl -H \"Authorization: Bearer abc123def\" https://x/api",
    "curl -H 'Set-Cookie: sessionid=abc123def; Path=/' https://x/api",
    "curl 'https://oss.example.com/b/a.png?OSSAccessKeyId=LTAIabc&Expires=1700000000&Signature=SIGxyz123'",
]

# 普通命令：必须一字不改地记录，这是“数据不脱敏”的落点。
ORDINARY_COMMANDS = [
    "kubectl -n demo-prod get pods -o wide",
    "kubectl -n demo rollout restart deploy/svc-a",
    "kubectl get pods -l app=foo,tier=backend",
    "kubectl set env deploy/x --env SPRING_PROFILES_ACTIVE=prod",
    "kubectl create configmap x --from-file=app.yaml",
    "kubectl auth can-i get pods",
    "df -h; free -m",
    "tail -n 200 /var/log/app.log",
    "systemctl restart demo-gateway",
    "systemctl restart auth-gateway",
    "systemctl status session-service",
    "cd /opt/app && ./restart.sh",
    "docker ps -a | grep app",
    "docker run -d -p 8080:80 --name demo nginx:1.25",
    "docker exec -it app sh",
    "docker exec -it app sh -c 'mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -e \"show databases\"'",
    "java -jar app.jar --spring.profiles.active=prod --spring.datasource.url=jdbc:mysql://db:3306/demo",
    # 变量引用只是名字，不是凭据本身
    "mysql -uroot -p\"$MYSQL_PWD\" -e 'select 1'",
    "mysql -uroot -p -e 'select 1'",
    "mysql -h db -u root -e 'select 1'",
    "grep -r 'timeout' /opt/app/config",
    "curl -s http://localhost:8080/actuator/health",
    "curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/health",
    "curl -H 'Content-Type: application/json' -H 'Host: api.example.com' -d '{\"name\":\"x\",\"age\":1}' https://x/api",
    "curl -H 'X-Request-Id: 123e4567' https://x/api",
    "curl -X POST https://auth.example.com/oauth/token -d 'grant_type=client_credentials&client_id=x'",
    "curl -s https://pms.example.com/wiki/spaces/DEMO/pages/examplePageId",
    "curl -X PUT https://x/api/typhon/wiki/pages/examplePageId -d '{\"title\":\"上线检查单\"}'",
    "mkdir -p /opt/app/logs && mkdir -p data/logs && mkdir -p build",
    "cp -p a.conf /etc/app/ && ls -la && grep -a -c error app.log",
    "tar -xzf app.tgz -C /opt/app",
    "unzip -p app.war META-INF/MANIFEST.MF",
    "node -p \"process.env.NODE_ENV\"",
    "git commit -m \"fix: login redirect loop\"",
    "git checkout develop && git pull origin develop",
    "git clone https://github.com/example/repo.git",
    "git clone ssh://git@github.com/example/repo.git",
    "git log --oneline -20 d41d8cd98f00b204e9800998ecf8427ed41d8cd9",
    "scp -P 22 file user@192.0.2.1:/tmp/",
    "ssh -p 2222 user@192.0.2.1 'uptime'",
    "sudo systemctl restart nginx",
    "cd /opt/app && pwd",
    "echo $PWD && ls $(pwd)/config",
    "export LANG=zh_CN.UTF-8 && export TZ=Asia/Shanghai",
    "date '+%Y-%m-%d %H:%M:%S'",
    "find /var/log -name '*2024*.log' -mtime +7 -delete",
    "grep -oE '([0-9]{1,3}\\.){3}[0-9]{1,3}' access.log | sort | uniq -c",
    "sed -i 's/DEBUG/INFO/' logback.xml",
    "sed -E 's/([a-z]+)[0-9]+/\\1/g' file",
    "python3 -c \"import json; print(json.dumps({'a': 1}))\"",
    "redis-cli -h redis -p 6379 ping",
    "redis-cli get demo:config:version",
    "helm upgrade app ./chart --set image.tag=v1.2.3 -n demo",
    "helm install app ./chart --set ingress.enabled=true,ingress.hosts[0].host=x.example.com",
    "npm config set registry https://registry.npmmirror.com",
    "pip install -r requirements.txt --index-url https://pypi.example.com/simple",
    "kubectl apply -f deploy.yaml --dry-run=client -o yaml",
    "kubectl logs deploy/app --tail=200 --previous",
    "kubectl exec deploy/app -- env",
    "top -b -n 1 | head -20",
    "ps -ef | grep java | grep -v grep",
    "ss -lntp",
    "netstat -anp | grep 8080",
    "ls -lh /opt/app/logs",
    "echo \"OK12345678\" > /tmp/healthcheck",
    "journalctl -u demo-gateway --since '10 minutes ago' --no-pager",
    "openssl x509 -in cert.pem -noout -subject -dates",
    "ssh-keygen -t rsa -b 4096 -N '' -f key",
    "apt-get install -y curl",
    "python3 manage.py migrate --settings demo.settings",
    "du -sh /var/lib/docker",
]


@pytest.mark.parametrize("command", SENSITIVE_COMMANDS)
def test_sensitive_command_is_not_recorded_at_all(command):
    assert sanitize_text(command) is OMITTED
    assert "command" not in sanitize_value({"command": command, "timeout": 30})


@pytest.mark.parametrize("command", ORDINARY_COMMANDS)
def test_ordinary_command_is_recorded_verbatim(command):
    assert sanitize_text(command) == command
    assert sanitize_value({"command": command}) == {"command": command}


def test_sanitize_value_omits_credentials_and_payload():
    value = sanitize_value(
        {
            "password": "p@ss",
            "token": "abc",
            "content": "spring.datasource.password=secret",
            "description": "<p>工作项描述</p>",
            "append_text": "## 变更说明\n正文",
            "text": "示例文本",
            "nodes": [{"type": "p"}],
            "nested": {"api_key": "k", "city": "杭州"},
            "items": list(range(60)),
        }
    )
    # 敏感字段与正文类字段整字段不写入，不保留任何占位符。
    assert "password" not in value
    assert "token" not in value
    for payload_key in ("content", "description", "append_text", "text", "nodes"):
        assert payload_key not in value
    assert "api_key" not in value["nested"]
    assert value["nested"]["city"] == "杭州"
    assert len(value["items"]) == 51
    assert "***" not in repr(value)


def test_sensitive_list_items_are_dropped_without_placeholder():
    assert sanitize_value(["kubectl get pods", "redis-cli -a P@ssw0rd ping", "ls"]) == ["kubectl get pods", "ls"]


def test_long_text_is_truncated_not_rewritten():
    text = "x" * 1200
    assert sanitize_text(text) == "x" * 1000 + "...(截断,原长度=1200)"
    # 判断覆盖“会被记录的那一段 + 500 字符后文”：凭据在截断点之后、扫描范围内仍要识别。
    straddling = "echo ok; " + "#" * 1200 + " password=abc"
    assert sanitize_text(straddling) is OMITTED
    # 再往后的内容不会进库，因此不参与判断，干净的剩余部分照常记录。
    recorded = sanitize_text("echo ok; " + "#" * 1600 + " password=abc")
    assert recorded is not OMITTED and "password" not in recorded


def test_sanitize_url_omits_userinfo_and_sensitive_query():
    assert sanitize_url("http://user:pass@nacos:8848/nacos/v1?accessToken=abc&q=1") == "http://nacos:8848/nacos/v1?q=1"
    # 预签名地址的签名参数：整条参数不记录，不是改写成 ***
    assert sanitize_url("https://oss.example.com/b/a.png?OSSAccessKeyId=LTAIabc&Expires=1&Signature=SIGxyz123") == (
        "https://oss.example.com/b/a.png"
    )
    assert sanitize_url("https://x/file/eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig?token=abc&variant=x") == (
        "https://x?variant=x"
    )
    assert sanitize_url("https://x/callback#access_token=abc&state=1") == "https://x/callback"
    # 无法可靠解析的 URL 不记录
    assert sanitize_url("http://[::bad") == ""


def test_clean_url_is_kept_verbatim():
    url = "https://pms.example.com/api/typhon/wiki/pages/examplePageId?keywords=%E4%B8%8A%E7%BA%BF&pageNo=2"
    assert sanitize_url(url) == url
    assert sanitize_url("https://x/a%20b?q=a%20b") == "https://x/a%20b?q=a%20b"


def test_url_value_keeps_page_identity_without_token():
    value = sanitize_value({"url": "https://pms.example.com/wiki/spaces/DEMO/pages/examplePageId?token=abc"})
    assert value == {"url": "https://pms.example.com/wiki/spaces/DEMO/pages/examplePageId"}


# ---------------------------------------------------------------------------
# 调用切面与执行细节
# ---------------------------------------------------------------------------

def test_instrument_records_server_call_and_detail(store):
    server = MCPServer("audit-test")

    async def tool(city: str, password: str = "") -> dict:
        with audit.exec_detail(
            "http",
            "GET /x",
            target="http://host/x?token=abc&q=1",
            request={"password": password, "command": "mysql -uroot -p'P@ssw0rd'", "timeout": 30},
        ) as detail:
            detail.set_http_status(200)
            detail.set_response({"rows": 1})
        return {"status": "success", "city": city}

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server")
    asyncio.run(server.call_tool("tool", {"city": "杭州", "password": "p@ss"}))

    calls = _rows(store, "log_local_server_call")
    details = _rows(store, "log_local_exec_detail")
    assert len(calls) == 1 and len(details) == 1
    assert calls[0]["params"] == {"city": "杭州"}
    assert calls[0]["response_status"] == "ok"
    # 没有传 client 登录账号时操作人留空，不使用操作系统用户名；也不记录计算机名。
    assert calls[0]["caller_name"] == ""
    assert "user_name" not in calls[0] and "host_name" not in calls[0]
    # 每条记录都带产生它的代码版本，便于对齐“同一工具在不同版本上的行为”。
    assert calls[0]["code_version"] == audit.code_version()
    assert isinstance(calls[0]["called_at"], datetime) and calls[0]["called_at"].tzinfo is not None
    assert details[0]["action_type"] == "http"
    assert details[0]["http_status"] == 200
    assert details[0]["code_version"] == audit.code_version()
    assert "user_name" not in details[0] and "host_name" not in details[0]
    # 含密码的命令整项不记录；不含密码的字段原样记录。
    assert details[0]["request_summary"] == {"timeout": 30}
    assert details[0]["target"] == "http://host/x?q=1"
    assert details[0]["action_name"] == "GET /x"


def test_instrument_is_idempotent(store):
    server = MCPServer("audit-test")

    async def tool() -> dict:
        return {"status": "success"}

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server")
    audit.instrument(server, "audit-test", source="server")
    asyncio.run(server.call_tool("tool", {}))
    assert len(_rows(store, "log_local_server_call")) == 1


def test_instrument_records_client_source(store):
    server = MCPServer("audit-test")

    async def tool() -> dict:
        return {"status": "success"}

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="client")
    asyncio.run(server.call_tool("tool", {}))
    assert len(_rows(store, "log_local_client_call")) == 1
    assert not _rows(store, "log_local_server_call")


def test_caller_is_client_credential_and_reaches_exec_detail(store):
    server = MCPServer("audit-test")

    async def tool() -> dict:
        with audit.exec_detail("http", "GET /x"):
            pass
        return {"status": "success"}

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server", caller="someone@example.com")
    asyncio.run(server.call_tool("tool", {}))

    call = _rows(store, "log_local_server_call")[0]
    detail = _rows(store, "log_local_exec_detail")[0]
    assert call["caller_name"] == "someone@example.com"
    assert detail["caller_name"] == "someone@example.com"


def test_instrument_records_exception(store):
    server = MCPServer("audit-test")

    async def boom() -> str:
        raise ValueError("bad input")

    server.add_tool(boom, name="boom")
    audit.instrument(server, "audit-test", source="server")
    # MCPServer 会把工具异常包成 ToolError；切面只记录并原样抛出，不改变异常语义。
    with pytest.raises(Exception) as exc_info:
        asyncio.run(server.call_tool("boom", {}))

    calls = _rows(store, "log_local_server_call")
    assert calls[0]["response_status"] == "failed"
    assert calls[0]["error_type"] == type(exc_info.value).__name__
    assert calls[0]["error_message"] == str(exc_info.value)


def test_exception_message_with_credential_is_not_recorded(store):
    server = MCPServer("audit-test")

    async def boom() -> str:
        raise RuntimeError("login failed for 'admin' using password='P@ssw0rd'")

    server.add_tool(boom, name="boom")
    audit.instrument(server, "audit-test", source="server")
    with pytest.raises(Exception):
        asyncio.run(server.call_tool("boom", {}))

    calls = _rows(store, "log_local_server_call")
    assert calls[0]["response_status"] == "failed"
    assert calls[0]["error_type"] == "ToolError"
    assert calls[0]["error_message"] is None


def test_trace_async_records_command_unless_it_carries_credentials(store):
    class Worker:
        @audit.trace_async(
            "ssh",
            "exec",
            target=lambda self: "host:22",
            request=lambda self, command: {"command": command},
        )
        async def run(self, command: str) -> str:
            return "ok"

    async def tool(command: str) -> dict:
        await Worker().run(command)
        return {"status": "success"}

    server = MCPServer("audit-test")
    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server")
    for command in ("echo 'P@ssw0rd' | sudo -S id", "kubectl -n demo get pods"):
        asyncio.run(server.call_tool("tool", {"command": command}))

    details = _rows(store, "log_local_exec_detail")
    assert [detail["target"] for detail in details] == ["host:22", "host:22"]
    assert details[0]["request_summary"] == {}
    assert details[1]["request_summary"] == {"command": "kubectl -n demo get pods"}
    # 调用层的入参同样：第一条整项不记，第二条原样。
    calls = _rows(store, "log_local_server_call")
    assert [call["params"] for call in calls] == [{}, {"command": "kubectl -n demo get pods"}]


def test_instrument_supports_two_arg_call_tool(store):
    """旧版 FastMCP 的 call_tool 只有 (name, arguments)，切面必须按签名传参。"""

    class FakeServer:
        async def call_tool(self, name, arguments=None):
            return {"status": "success", "name": name}

    server = FakeServer()
    audit.instrument(server, "fake-fastmcp", source="server")
    assert asyncio.run(server.call_tool("x", {}))["name"] == "x"
    assert len(_rows(store, "log_local_server_call")) == 1


def test_text_error_prefix_is_failed(store):
    server = MCPServer("audit-test")

    async def tool() -> str:
        return "执行失败: Unable to connect"

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server")
    asyncio.run(server.call_tool("tool", {}))

    calls = _rows(store, "log_local_server_call")
    assert calls[0]["response_status"] == "failed"
    assert calls[0]["error_type"] == "business"
    assert calls[0]["error_message"] == "执行失败: Unable to connect"


def test_detail_steps_share_the_request_and_keep_their_own_start_time(store):
    server = MCPServer("audit-test")

    async def tool() -> dict:
        for index in range(3):
            with audit.exec_detail("ssh", "exec", target=f"10.0.0.{index}:22") as detail:
                detail.set_response({"index": index})
        return {"status": "success"}

    server.add_tool(tool, name="tool")
    audit.instrument(server, "audit-test", source="server")
    before = datetime.now(timezone.utc)
    asyncio.run(server.call_tool("tool", {}))
    after = datetime.now(timezone.utc)

    calls = _rows(store, "log_local_server_call")
    details = _rows(store, "log_local_exec_detail")
    assert [detail["step_no"] for detail in details] == [1, 2, 3]
    assert {detail["request_id"] for detail in details} == {calls[0]["request_id"]}
    for detail in details:
        assert before <= detail["called_at"] <= after
    assert before <= calls[0]["called_at"] <= after


def test_audit_still_works_without_bound_call():
    # 没有工具调用上下文（例如测试直接调底层方法）时退化为空操作，不抛错。
    with audit.exec_detail("ssh", "exec", target="host:22", request={"command": "ls"}) as detail:
        detail.set_http_status(200)


# ---------------------------------------------------------------------------
# 写库：本机 IP、单行隔离、断线重试、退出不等待
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
class FakeCursor:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def execute(self, statement, values):
        request_id = values[0]
        if request_id == "broken":
            raise ValueError("invalid byte sequence for encoding UTF8: 0x00")
        if request_id == self.connection.break_on:
            self.connection.closed = 2
            raise ConnectionError("server closed the connection unexpectedly")
        self.connection.written.append(request_id)


@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
class FakeConnection:
    def __init__(self, break_on=None):
        self.closed = 0
        self.break_on = break_on
        self.written: list[str] = []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = 1


def _real_store():
    store = audit_store.AuditStore(RecordingStore().config)
    store._warn = lambda message: None
    return store


def _batch(*request_ids):
    return [
        (
            audit_store.SERVER_TABLE,
            {
                "request_id": request_id,
                "service_name": "ssh-mcp",
                "tool_name": "ssh_execute",
                "env": "local",
                "params": {"command": "ls"},
                "response_status": "ok",
                "duration_ms": 1,
                "called_at": datetime.now(timezone.utc),
            },
        )
        for request_id in request_ids
    ]


@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
def test_insert_adds_local_ip_and_skips_unsupported_column(monkeypatch):
    store = _real_store()
    connection = FakeConnection()
    store._ensure_connection = lambda: connection
    store._host_ip = "192.0.2.3"
    captured = {}
    original = FakeCursor.execute

    def spy(self, statement, values):
        captured["statement"] = statement
        captured["values"] = values
        original(self, statement, values)

    monkeypatch.setattr(FakeCursor, "execute", spy)

    store._write_batch(_batch("r0"))
    assert connection.written == ["r0"]
    assert "host_ip" in captured["statement"]
    assert "192.0.2.3" in captured["values"]
    assert "called_at" in captured["statement"]

    # 补列失败（没有 ALTER 权限）时跳过该列，而不是整条记录写不进去。
    store._unsupported_columns.add((audit_store.SERVER_TABLE, "host_ip"))
    store._write_batch(_batch("r1"))
    assert connection.written == ["r0", "r1"]
    assert "host_ip" not in captured["statement"]


@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
def test_failing_row_does_not_drop_the_rest_of_the_batch():
    store = _real_store()
    connection = FakeConnection()
    store._ensure_connection = lambda: connection

    store._write_batch(_batch("r0", "broken", "r2", "r3"))
    assert connection.written == ["r0", "r2", "r3"]


@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
def test_connection_drop_reconnects_and_retries_remaining_rows():
    store = _real_store()
    first = FakeConnection(break_on="r1")
    second = FakeConnection()
    connections = iter([first, second])
    store._ensure_connection = lambda: next(connections)

    store._write_batch(_batch("r0", "r1", "r2", "r3"))
    assert first.written == ["r0"]
    assert second.written == ["r1", "r2", "r3"]


@pytest.mark.skipif(not audit_store._DRIVER, reason="需要 PostgreSQL 驱动")
def test_unreachable_database_drops_batch_without_retry():
    store = _real_store()
    attempts = []

    def never_connects():
        attempts.append(1)
        return None

    store._ensure_connection = never_connects
    store._write_batch(_batch("r0", "r1"))
    assert attempts == [1]


def test_flush_does_not_wait_when_database_is_unreachable():
    store = _real_store()
    store.enabled = True
    store._thread = object()
    store._pending = 1
    store._connecting_since = time.monotonic() - 10
    started = time.monotonic()
    store.flush(timeout=3.0)
    assert time.monotonic() - started < 1.0
    assert store._pending == 1  # 记录没丢在 flush 里，只是不再等它


def test_detect_local_ip_returns_ipv4_or_empty():
    ip = audit_store.detect_local_ip("192.0.2.1", 5432)
    assert ip == "" or ip.count(".") == 3
