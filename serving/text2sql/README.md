# serving/text2sql/: hỏi đáp bằng ngôn ngữ tự nhiên trên Gold

Câu hỏi tiếng Việt hoặc tiếng Anh → Gemini sinh **một** câu SQL Trino → kiểm tra → chạy trên Trino bằng user chỉ đọc →
bảng kết quả, biểu đồ đơn giản và giải thích. Đi kèm bộ **đánh giá độ chính xác** theo kết quả chạy.

## Luồng

1. **Ngữ cảnh** (`t2s/context.py`), dựng từ chính tài liệu của repo để không lệch với pipeline:
   - `guide.md`: quy tắc nghiệp vụ viết tay (cohort, giờ VN, tính tỷ lệ từ tổng, chọn bảng, mã `ZZ`/`-1`);
   - schema thật của `nessie.gold` lấy từ `information_schema` của Trino khi khởi động;
   - biểu thức metric chuẩn từ `config/metrics.json` (cùng file Superset dùng);
   - 5 câu hỏi mẫu kèm SQL từ `docs/sql-examples.md` (mục Gold).
2. **Sinh SQL** (`t2s/llm.py`): Gemini qua `google-genai`, `temperature = 0`, trả JSON `{sql, explanation}` theo
   schema. Câu không trả lời được bằng dữ liệu (ví dụ băng thông) → `sql` rỗng, hệ thống từ chối.
3. **Kiểm tra** (`t2s/sqlguard.py`): parse bằng `sqlglot` (dialect Trino), không so khớp chuỗi:
   - đúng một câu truy vấn (SELECT, WITH, UNION); có INSERT/DELETE/DDL ở bất kỳ đâu trong cây là từ chối;
   - chỉ bảng `nessie.gold.*` có thật; bảng viết thiếu catalog/schema được ghi đầy đủ;
   - không có LIMIT ngoài cùng thì thêm `T2S_ROW_LIMIT` (mặc định 1000).
   Lớp thứ hai: user Trino `text2sql` chỉ có quyền đọc catalog `nessie` (`serving/trino/rules.json`), mỗi truy vấn
   tối đa `T2S_QUERY_TIMEOUT` (60 giây).
4. **Tự sửa** (`t2s/engine.py`): SQL bị từ chối hoặc Trino báo lỗi (cột sai, sai cú pháp…) thì thông điệp lỗi được
   gửi lại cho Gemini để viết lại, tối đa `T2S_MAX_ATTEMPTS` (3) lần.
5. **Giao diện** (`app.py`, Streamlit): ô câu hỏi, sáu câu gợi ý (bấm là chạy), giải thích, biểu đồ, bảng, tải CSV,
   SQL đã chạy, các lần thử, các câu đã hỏi trong phiên. `t2s/present.py` chọn cách vẽ theo dạng kết quả: thẻ số (một
   dòng), đường (có cột thời gian), cột ngang (theo nhóm) hoặc chỉ bảng. Mã số như `af`, `asn` là nhãn, không vẽ thành số đo.

## Chạy

1. Lấy key miễn phí tại https://aistudio.google.com/apikey, điền `GEMINI_API_KEY=...` vào `.env`. Đổi model bằng
   `GEMINI_MODEL` (mặc định `gemini-3.5-flash-lite`; danh sách model xem trong AI Studio). Ngày 2026-12-01 các model
   Flash lớn hơn (3.5/3.7/3.8) liên tục báo 503 quá tải ở gói free; alias `gemini-flash-latest` không tồn tại.
2. Cần Trino và dữ liệu Gold (core stack):

```bash
docker compose --profile text2sql up -d --build text2sql
```

Mở http://localhost:8501.

## Đánh giá

`eval/questions.yaml`: 37 câu hỏi tiếng Việt (30 dev, 7 holdout), mỗi câu có SQL đáp án viết tay. Các câu được chia theo nhóm (KPI, thời
gian, quốc gia, nhà mạng, percentile, IPv4/IPv6, độ phủ, bất thường, traceroute, ngoài phạm vi) và theo độ khó. Bộ này
không trùng với 5 câu mẫu đưa vào prompt; test `tests/text2sql/test_evaluate.py` kiểm tra điều đó.

```bash
# Kiểm tra bộ chấm: dùng SQL đáp án làm dự đoán, phải đạt 37/37, không gọi Gemini
docker compose --profile text2sql run --rm text2sql python -m t2s.evaluate --oracle
# Đánh giá thật (khoảng 37 x 6 giây vì hạn mức gói free); vài câu: --ids q01,q12; đặt nhãn: --tag v3
docker compose --profile text2sql run --rm text2sql python -m t2s.evaluate
```

**Cách chấm** (execution accuracy, `t2s/evaluate.py`): chạy cả SQL đáp án và SQL dự đoán. Câu đúng khi số dòng bằng
nhau và mỗi cột của đáp án khớp một cột khác nhau của dự đoán:
- bỏ qua tên cột, thứ tự cột và cột thừa;
- số được làm tròn 4 chữ số có nghĩa;
- câu xếp hạng (`order: true`) phải đúng cả thứ tự dòng.
Câu ngoài phạm vi đúng khi hệ thống từ chối.

Giới hạn của cách chấm: so từng cột như tập hợp nên không kiểm tra các giá trị trên cùng một dòng có đi đúng cặp với
nhau không. Với bộ câu hỏi này, mỗi câu có ít cột nên rủi ro thấp.

Kết quả ghi vào `eval/results/<thời điểm>-<model>.md` và `.json`: tỷ lệ đúng theo nhóm và độ khó, số câu phải tự sửa,
thời gian và token trung bình, ghi chú từng câu.

Dữ liệu trả lời phụ thuộc trạng thái Gold lúc chạy. Sau khi backfill hay dựng lại Gold, chạy lại `--oracle` trước để
chắc mọi câu đáp án vẫn chạy được.

## Kết quả (2026-12-01, `gemini-3.5-flash-lite`, gói free)

Bộ câu hỏi gồm hai tập:
- **dev** (q01–q30): viết trước, dùng để phân tích lỗi rồi sửa `guide.md`;
- **holdout** (q31–q37): viết sau khi sửa, chưa từng dùng để chỉnh prompt.

| Lần chạy | Prompt | dev | holdout |
|---|---|---|---|
| `v1` | `guide.md` ban đầu | 26/30 (87%) | — |
| `v2` | thêm 3 quy tắc sau khi phân tích lỗi v1 | 26/30 (87%) | 7/7 |
| `v2-run2` | như v2, chạy lại | 28/30 (93%) | 7/7 |

Chi tiết từng lần: `eval/results/`. Thời gian trung bình 2,5–3,8 giây mỗi câu, khoảng 6.000 token mỗi câu (gần như
toàn bộ là ngữ cảnh). Không câu nào phải tự sửa lỗi: mọi SQL sinh ra đều qua bộ kiểm tra và chạy được ngay, nên các
lỗi đều là sai về ý nghĩa, không phải sai cú pháp.

**Phân tích lỗi:**

| Kiểu lỗi | Câu | Ghi chú |
|---|---|---|
| Tự lọc "ngày gần nhất" khi câu hỏi không nêu ngày | q13, q25 (v1) | Do quy tắc "hôm nay" trong guide bị áp dụng quá đà. v2 nói rõ: không nhắc thời gian thì dùng toàn bộ dữ liệu |
| Trả cả danh sách khi hỏi "nào cao nhất" | q14, q25 (v1) | v2 thêm quy tắc về hình dạng kết quả |
| Không loại nhóm "Chưa biết" khi hỏi "nhà mạng nào" | q14 (v1, v2) | Vẫn còn sau khi thêm quy tắc |
| Gộp sai đơn vị đếm | q21 (v1), q23 (v2) | q21: chia theo measurement thay vì một tổng. q23: `COUNT(*)` thay vì đếm số giờ phân biệt, trong khi một nhà mạng có nhiều ASN và nhiều measurement mỗi giờ |
| Thêm chiều không được hỏi | q07 (v2, v2-run2) | Chia thêm theo target |
| Đáp án có thể bàn lại | q13 (v2, v2-run2) | Model loại nhóm loại mạng NULL; câu hỏi không nói rõ có tính nhóm chưa biết không |

**Nhận xét:**
- Dù đặt `temperature = 0`, kết quả vẫn dao động giữa các lần chạy (v2: 26 và 28 câu đúng trên dev). Muốn so sánh
  hai cấu hình thì nên chạy mỗi cấu hình nhiều lần.
- Điểm dev của v2 lạc quan hơn thực tế vì quy tắc được viết sau khi nhìn thấy lỗi. Holdout 7/7 cho thấy các quy
  tắc không chỉ khớp riêng bộ dev, nhưng 7 câu là mẫu nhỏ.
- Các model Flash lớn hơn (3.5, 3.7, 3.8) đều báo 503 quá tải lúc đo nên chưa so được.

## File

| File | Vai trò |
|---|---|
| `app.py` | Giao diện Streamlit |
| `t2s/present.py` | Chọn biểu đồ và nhãn cột cho kết quả |
| `.streamlit/config.toml` | Màu nền sáng, nền tối |
| `guide.md` | Quy tắc nghiệp vụ đưa vào prompt |
| `t2s/config.py` | Biến môi trường, đường dẫn tài liệu dùng làm ngữ cảnh |
| `t2s/context.py` | Dựng system prompt (guide + schema + metric + ví dụ) |
| `t2s/llm.py` | Gọi Gemini, đổi lỗi hạn mức/model thành thông điệp dễ hiểu |
| `t2s/sqlguard.py` | Kiểm tra và chuẩn hoá SQL |
| `t2s/db.py` | Chạy SQL trên Trino, đọc schema Gold |
| `t2s/engine.py` | Vòng sinh → kiểm tra → chạy → tự sửa |
| `t2s/evaluate.py` | Đánh giá theo bộ câu hỏi |
| `eval/questions.yaml` | 37 câu hỏi kèm SQL đáp án (dev + holdout) |
| `Dockerfile` | Image `ripe-atlas-text2sql` (nhóm dependency `text2sql` trong `pyproject.toml`) |

Test offline (không cần Gemini/Trino): `tests/text2sql/` (bộ kiểm tra SQL, bộ chấm, vòng tự sửa với LLM giả).

**Dữ liệu gửi đi:** câu hỏi, schema, tài liệu metric và các SQL lỗi được gửi tới Gemini. Kết quả truy vấn không được gửi.
Với gói free, Google có thể dùng nội dung gửi lên để cải thiện sản phẩm. Dữ liệu RIPE Atlas là dữ liệu công khai.
