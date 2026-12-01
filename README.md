# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 回执核对受理号

执行回执办结投递的同时，会在独立的核对库（`runtime/reconciliation.sqlite3`）幂等派出一个回执核对受理号（形如 `RC-000001`），响应中带回 `case_no`。投递库与核对库分离：核对库短暂写入失败时投递仍保持已完成，接口返回 HTTP 503，调用方凭原确认令牌重试即可，已完成的投递不会丢失。

- `POST /api/dispatch/jobs/{id}/retry`：原节点在应答丢失或核对库中断后重试，同一接收确认只派一项核对工作，重复调用返回同一受理号；令牌与原确认不一致返回 409，且不会生成新的受理号。
- `GET /api/dispatch/reconciliation/jobs/{id}`：核对岗按投递查回受理号，与节点重试收敛到同一条记录，确认内容（业务编号、消息、执行节点）与原投递保持关联。
- `GET /api/dispatch/reconciliation/cases` / `.../cases/{case_no}` / `.../cases/{case_no}/events`：受理号清单、详情与全部派单/结案尝试留痕（含被拒的失效令牌）。
- `POST /api/dispatch/reconciliation/cases/{case_no}/close`：核对岗按受理号并携带原确认令牌提交结案。令牌不符返回 409 且结论不变；已结案的受理号重复提交保持首个合法结论，因此一笔回执核对总共只有一个合法结论。

令牌在核对库中仅保存 SHA-256 指纹；每次派单、结案与拒绝尝试都写入事件表，晚到的补证可追溯到原接收确认。
