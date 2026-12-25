# Run workflow

Chạy một workflow khác trong workspace, **chờ nó xong** và lấy output của nó để dùng ở các node sau. Dùng để tách phần dùng chung ra một workflow riêng, gọi nó cho từng item trong **For each**, hoặc rẽ nhánh theo kết quả của nó.

Chỉ cần kích cho workflow khác chạy mà không cần kết quả thì dùng node **Emit event**.

## Input

| Ô | Mặc định | Điền gì |
| --- | --- | --- |
| `workflow` | (bắt buộc) | Chọn workflow. Node luôn chạy **bản đang publish** của nó lúc node chạy, cùng môi trường (env) với run này |
| `input` | `{}` | Input của workflow đó, một JSON object đúng input schema của nó, tối đa 256 KB. Dữ liệu lớn hơn thì truyền bằng file |
| `output_schema` | (tự điền) | Dạng output của workflow, để các node sau chọn được field. Editor điền khi bạn chọn workflow; workflow đó đổi output thì bấm **Refresh** |

## Output

```json
{
  "run": { "id": "0196f1c2-…", "no": 137 },
  "output": { "name": "Ann", "score": 82 }
}
```

`output` là output của **action node xong sau cùng** trong workflow kia, ví dụ `{{ nodes.call_1.output.output.score }}`. Workflow kết thúc bằng nhiều nhánh song song thì đó là nhánh xong sau, mỗi lần có thể khác: hãy gom về một node cuối (ví dụ **Transform data**).

## Workflow được gọi thấy gì

- `{{ input }}`: `input` của node này.
- `{{ trigger.body.source }}`: run, workflow và node đã gọi nó.

Không cần tạo trigger cho workflow đó. Run của nó là run thật, hiện ở trang **Runs** với nguồn **Workflow**, và tính credit như mọi run.

## Chờ và hủy

- **Max wait** (Settings) mặc định 1 giờ, tối đa 7 ngày, tính cả lúc run kia xếp hàng vì workflow của nó đầy. Workflow kia có node **Ask human** thì đặt dài hơn thời gian chờ người trả lời.
- Hết Max wait: node báo `TIMEOUT` và run kia bị **hủy**.
- Run này bị hủy, bị lỗi ở nhánh khác hay kết thúc: run kia cũng bị **hủy**. Việc nó đã làm (email đã gửi, file đã ghi) không được hoàn lại.
- **Max attempts** mặc định là 1. Mỗi lần thử lại là một run mới của workflow kia, nên chỉ tăng khi workflow đó chạy lại được an toàn.

## Lỗi

| Mã | Nghĩa là |
| --- | --- |
| `WORKFLOW_NOT_FOUND` | Workflow đã bị xóa, hoặc không ở workspace này |
| `WORKFLOW_NOT_ACTIVE` | Workflow chưa publish hoặc đang tạm dừng |
| `INVALID_INPUT` | `input` không đúng input schema của workflow; message nêu từng field |
| `LOOP_DETECTED` | Workflow đã có trong chuỗi run dẫn tới đây: một workflow không gọi lại chính nó, kể cả qua workflow khác |
| `QUEUE_FULL` | Workflow đầy và hàng chờ cũng đầy |
| `CREDITS_EXHAUSTED` | Workspace hết credit |
| `RUN_NOT_STARTED` | Không khởi động được run kia |
| `CHILD_RUN_FAILED` | Run kia lỗi; message có số run và lỗi của nó |
| `CHILD_RUN_CANCELLED` | Có người hủy run kia |
| `TIMEOUT` | Hết Max wait |

Muốn run này đi tiếp dù run kia lỗi thì đặt **On error** là **Continue**: output khi đó là `null`.

## Lưu ý

- **Chạy thử trong editor cũng tạo run thật** ở workflow kia, theo env của lần test. Run test bị xóa sau 1 ngày, nên không chờ được lâu hơn.
- Workflow có node này không dùng được **Call and get result** (`/call`) của API trigger.
