# xaas-runner

Worker chạy các run của XaaS Workflows. Mỗi run là một instance của Cloudflare Workflows (`RunEngine`, `src/cf-engine.ts`), có id là id của run; runner đọc workflow từ database, gọi node qua service binding và ghi kết quả. Kiến trúc: `xaas-workflows/docs/kien-truc-upstash-cloudflare-hono.md`.

| Route | Ai gọi | Xác thực |
| --- | --- | --- |
| `POST /engine/start`, `event`, `stop`, `sweep` | Ingress: bắt đầu, đánh thức, dừng run; kết thúc run mà engine đã dừng | Chữ ký `CALLBACK_SIGNING_KEY` |
| `POST /run/call` | Ingress, qua service binding: chạy cả run trong một request, tối đa 25 giây (`src/call.ts`) | HMAC bằng `CALLBACK_SIGNING_KEY` |
| `GET /nodes/<tên Worker>/health` | Script deploy node | Bearer `RUNNER_ADMIN_TOKEN` |
| `GET /health` | Uptime monitor | Không |

| File | Nội dung |
| --- | --- |
| `src/index.ts` | Các route, vòng lặp chạy run, đường gọi node |
| `src/engine.ts` | Thân của từng step và toàn bộ SQL |
| `src/logic.ts` | Phần thuần logic: template, điều kiện, phân loại lỗi (có test) |

## Deploy lên Cloudflare

Thứ tự giữa các Worker: **node → runner → ingress**. Runner chỉ deploy được khi mọi Worker trong mục `services` của `wrangler.jsonc` đã tồn tại trên Cloudflare.

### Lần đầu

1. Cài dependency và đăng nhập Cloudflare (một lần cho mỗi máy):

```bash
npm install
```

```bash
npx wrangler login
```

2. Deploy các node đang được bind. Cách thường dùng là chạy script từ repo app, script này cũng tự deploy runner khi có binding mới:

```bash
npm --prefix ../../xaas-workflows run nodes:deploy
```

3. Đặt secret. Mỗi lệnh sẽ hỏi giá trị; nếu Worker chưa tồn tại, wrangler hỏi có tạo không, chọn có.

```bash
npx wrangler secret put DATABASE_URL
```

```bash
npx wrangler secret put QSTASH_TOKEN
```

```bash
npx wrangler secret put QSTASH_CURRENT_SIGNING_KEY
```

```bash
npx wrangler secret put QSTASH_NEXT_SIGNING_KEY
```

```bash
npx wrangler secret put RUNNER_ADMIN_TOKEN
```

| Secret | Lấy ở đâu |
| --- | --- |
| `DATABASE_URL` | Connection string của PlanetScale Postgres, cùng database với app; giữ `?sslmode=verify-full`, bỏ `sslrootcert` |
| `QSTASH_TOKEN` | Upstash console, mục QStash; runner dùng để báo ingress khi run hoặc node kết thúc |
| `RUNNER_ADMIN_TOKEN` | Tự sinh một chuỗi ngẫu nhiên dài; đặt cùng giá trị vào `.env` của app |
| `CALLBACK_SIGNING_KEY` | Tự sinh một chuỗi ngẫu nhiên dài; **cùng giá trị** với ingress (runner ký `callback_url` của node Async, ingress kiểm) |
| `RESOURCE_TOKEN_SECRET` | Tự sinh một chuỗi ngẫu nhiên dài; **cùng giá trị** với `xaas-resource-broker`: runner ký token run cho mỗi lần gọi node, broker kiểm. Thiếu thì mọi action node fail |
| `UPSTASH_REDIS_REST_URL`, `UPSTASH_REDIS_REST_TOKEN` | Redis của số dư credit (cột mốc 32), cùng giá trị với app. Runner trừ credit của `usage` node báo (built-in key). Thiếu thì usage vẫn ghi vào `usage_events`, số dư Redis do sweep đối soát chỉnh |
| `QSTASH_URL` (tùy chọn) | Chỉ khi QStash của bạn không ở endpoint mặc định (theo vùng); đặt bằng `wrangler secret put` như trên |

4. Deploy:

```bash
npm run deploy
```

Wrangler in ra URL của Worker, dạng `https://xaas-runner.<subdomain>.workers.dev`. Đây là giá trị của `RUNNER_URL` trong `.env` của app.

5. Nối với các phần khác:

- Trong `.env` của app: `RUNNER_URL` và `RUNNER_ADMIN_TOKEN`, để script deploy node kiểm tra được health.

### Kiểm tra sau khi deploy

```bash
curl https://xaas-runner.<subdomain>.workers.dev/health
```

Kết quả mong đợi: `{"ok":true}`.

```bash
curl -H "Authorization: Bearer <RUNNER_ADMIN_TOKEN>" https://xaas-runner.<subdomain>.workers.dev/nodes/node-core-echo-v1-0-0/health
```

Kết quả mong đợi: `"health":{"ok":true,…}`. Lỗi `node_not_bound` nghĩa là runner đang chạy chưa có binding tới node đó; `admin_token_not_configured` nghĩa là chưa đặt secret `RUNNER_ADMIN_TOKEN`.

Kiểm tra đầy đủ nhất là chạy một workflow thật qua ingress rồi xem bảng `runs`.

### Các lần sau

```bash
npm test
```

```bash
npm run typecheck
```

```bash
npm run deploy
```

- Deploy không gây gián đoạn: run đang hoạt động giữ code lúc nó bắt đầu; run chờ lâu thức dậy bằng code mới nhất (đo được sau 25 giờ). Đổi bảng hoặc API nội bộ phải tương thích với bản cũ cho tới khi các run đó xong.
- Secret giữ nguyên qua các lần deploy; chỉ đặt lại khi đổi giá trị.
- Thêm node hoặc version mới thì dùng script `nodes:deploy` ở repo app thay vì sửa `services` bằng tay. Script cũng ghi `../nodes.json`, là danh sách binding mà runner trên Cloudflare đang có.

### Thay đổi làm lệch step

Tên và thứ tự các step (`load`, `node:<id>`, `finish`) là giao kèo với những run đang chạy dở: một run đang chờ retry sẽ chạy tiếp bằng code mới nhưng dùng kết quả step cũ.

- Được phép deploy thẳng: sửa logic bên trong một step, thêm route, thêm binding.
- Đổi tên, bỏ hoặc đổi thứ tự step: phải giữ tương thích cho run đang chờ lâu. Run đó thức dậy bằng code mới và tìm lại kết quả step theo tên.
- For each (cột mốc 23) thêm step mới mà không đổi step cũ: `each:<id>`, các step của item có hậu tố `#<i>` (`node:<id>#<i>`, `node:<id>#<i>:<n>`, `wait:<id>#<i>:<n>`, `flow:<forEach>#<i>:<n>`, …) và `each-end:<id>`. Đồ thị không có For each chạy đúng các step như trước. Runner này cần cột `node_runs.iteration` và unique `(run_id, node_id, iteration)`: migrate trước khi deploy.
- Loop until (cột mốc 33) cũng chỉ thêm step: `loop:<id>`, các step của vòng có hậu tố `#<vòng − 1>` như item của For each (`node:<id>#<i>`, `flow:<loop>#<i>:<n>`, …), `until:<until>#<i>` sau mỗi vòng (tính điều kiện, ghi bản ghi của vòng và output của Loop cho vòng sau; bản ghi quá 64 KB làm run fail với `ROUND_TOO_LARGE`) và `loop-end:<id>`. Các vòng chạy lần lượt; Until rẽ `done` / `exhausted` trong step flow của đồ thị ngoài. Không cần migrate.

### Quay lại bản trước và xem log

```bash
npx wrangler rollback
```

```bash
npx wrangler tail
```

Log cũng xem được trên dashboard Cloudflare (Workers → xaas-runner → Observability). Từng step của một run xem ở dashboard Cloudflare, mục Workflows → `xaas-runs`, theo id trong bảng `runs`.

### Tên miền riêng (tùy chọn)

Muốn dùng tên miền riêng thay cho `workers.dev`, thêm vào `wrangler.jsonc` rồi deploy lại, sau đó cập nhật `RUNNER_URL` ở app:

```jsonc
"routes": [{ "pattern": "runner.example.com", "custom_domain": true }]
```

## Chạy ở local

Xem `../README.md`. Tóm tắt: chép `.dev.vars.example` thành `.dev.vars`, điền giá trị, rồi:

```bash
npm run dev
```

## Realtime (tùy chọn)

Runner ghi trạng thái run và node run lên Firebase Realtime Database qua REST để giao diện cập nhật không cần tải lại. Cần ba secret, cùng giá trị với app: `FIREBASE_CLIENT_EMAIL`, `FIREBASE_PRIVATE_KEY`, `FIREBASE_DATABASE_URL` (`npx wrangler secret put <TÊN>`). Thiếu thì runner bỏ qua việc ghi; ghi lỗi chỉ để lại một dòng log và không làm hỏng step vì Postgres là nguồn chính. Đường dẫn và rule: `xaas-workflows/.ai/rtdb-rules.md`.
