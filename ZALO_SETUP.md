# Tích hợp Canteen Campus với Zalo Bot

Bot cho phép nhân viên chat **1:1** với agent trong Zalo: hỏi menu, gợi ý món, nhận link đặt cơm.
Tích hợp theo [Zalo Bot Creator / Marketplace](https://bot.zaloplatforms.com) — cùng loại bot mà [OpenClaw Zalo channel](https://docs.openclaw.ai/channels/zalo) hỗ trợ.

```
User (Zalo DM)  →  Zalo Bot Platform  →  POST /api/zalo/webhook
                                              ↓
                                    vng-lunch (FastAPI)
                                              ↓
                                    Agent + Memory (AgentBase)
```

## Khác với OpenClaw Gateway

| | **vng-lunch (Custom Agent)** | **OpenClaw template** |
|---|---|---|
| Agent logic | Code Python hiện tại (menu, memory, LLM) | Template OpenClaw |
| Deploy | AgentBase runtime (Docker) | `/openclaws` trên AgentBase |
| Zalo wiring | Module `zalo_bot.py` + webhook | Plugin `@openclaw/zalo` |

Dự án này dùng **Custom Agent** để giữ chung logic với web và Teams.

## Bước 1 — Tạo bot token

1. Vào [bot.zaloplatforms.com](https://bot.zaloplatforms.com) và đăng nhập.
2. Tạo bot mới.
3. Copy **Bot Token** (dạng `12345689:abc-xyz`). Với Marketplace bot, token có thể nằm trong tin nhắn chào mừng sau khi tạo.

## Bước 2 — Cấu hình biến môi trường

Thêm vào file env khi deploy (hoặc runtime env trên AgentBase):

| Biến | Bắt buộc | Mô tả |
|------|----------|--------|
| `ZALO_BOT_TOKEN` | Có | Token từ Bước 1 |
| `ZALO_WEBHOOK_SECRET` | Không | Secret 8–256 ký tự; Zalo gửi trong header `X-Bot-Api-Secret-Token`. Nếu bỏ trống, app tự derive từ token (SHA256, 32 ký tự đầu). |
| `ZALO_DM_POLICY` | Không | `pairing` (mặc định), `open`, `allowlist`, `disabled` |
| `ZALO_ALLOW_FROM` | Không | Danh sách Zalo user ID, phân cách bằng dấu phẩy. Dùng `*` cho `open` qua allowlist. |

`GREENNODE_ENDPOINT_URL` được AgentBase tự inject — app dùng URL này để gọi `setWebhook` khi khởi động:

```
https://<endpoint>/api/zalo/webhook
```

## Bước 3 — Chính sách truy cập DM

Theo [OpenClaw Zalo docs](https://docs.openclaw.ai/channels/zalo):

### Pairing (mặc định)

- User lạ nhận mã xác thực (6 ký tự, hết hạn 1 giờ).
- User gửi lại đúng mã → được kích hoạt trong phiên runtime hiện tại.
- Để duyệt cố định qua redeploy: thêm Zalo `from.id` vào `ZALO_ALLOW_FROM` và đặt `ZALO_DM_POLICY=allowlist`.

### Open

```
ZALO_DM_POLICY=open
```

### Allowlist

```
ZALO_DM_POLICY=allowlist
ZALO_ALLOW_FROM=818e7bf147beaee0f7af,another_user_id
```

## Bước 4 — Deploy runtime

Redeploy `vng-lunch` với env mới (giữ nguyên LLM + memory vars). Sau khi ACTIVE, kiểm tra log — webhook sẽ được đăng ký tự động nếu `GREENNODE_ENDPOINT_URL` có sẵn.

Đăng ký webhook thủ công (nếu cần):

```bash
curl -X POST "https://bot-api.zaloplatforms.com/bot<TOKEN>/setWebhook" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://<endpoint>/api/zalo/webhook","secret_token":"<SECRET>"}'
```

## Bước 5 — Kiểm tra

1. Mở Zalo, tìm bot và gửi tin nhắn.
2. Với `pairing`: làm theo hướng dẫn mã xác thực.
3. Hỏi thử: *"Menu hôm nay có gì?"*

## Danh tính & bộ nhớ

| Kênh | Identity key | Ví dụ |
|------|--------------|-------|
| **Zalo** | Zalo user id (`from.id`) | `818e7bf147beaee0f7af` |
| **Web** (legacy) | VNG domain username | `truchnt` |
| **Teams** (legacy) | Phần trước `@` của email VNG (cùng key với web) | `truchnt` |

Zalo và web/Teams **tách biệt** — không dùng chung memory trừ khi map thủ công qua `ZALO_ALLOW_FROM` / logic tùy chỉnh sau này.

## Giới hạn (theo OpenClaw / Zalo Bot API)

| Tính năng | Trạng thái |
|-----------|------------|
| DM 1:1 | ✅ |
| Nhóm | ❌ Marketplace bot thường không vào được group |
| Tin nhắn văn bản | ✅ (chunk ≤ 2000 ký tự) |
| Hình / sticker / voice | ⚠️ Bot trả lời nhắc dùng text |
| Rich cards (`::item::`) | Mỗi món = 1 tin markdown (tên đậm + link đặt món) |
| Markdown (`parse_mode`) | ✅ in đậm, màu, link URL |

## Troubleshooting

| Triệu chứng | Cách xử lý |
|-------------|------------|
| 401 webhook | Kiểm tra `ZALO_WEBHOOK_SECRET` khớp với Zalo dashboard / derived secret |
| Bot không phản hồi | `ZALO_DM_POLICY`, pairing, hoặc allowlist |
| Webhook không nhận event | URL phải HTTPS; polling và webhook loại trừ lẫn nhau |
| 503 endpoint | `ZALO_BOT_TOKEN` chưa set trên runtime |

Tham khảo thêm: [Zalo Bot Platform webhook docs](https://bot.zapps.me/docs/webhook/)
