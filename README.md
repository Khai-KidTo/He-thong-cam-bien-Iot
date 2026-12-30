# He thong giam sat cam bien IoT

## Tinh nang

- Dang ky cam bien va tiep nhan so lieu qua REST API.
- RabbitMQ luu hang doi `sensor.readings`; API chi tra `202 Accepted` sau khi broker xac nhan.
- Monitor worker doc hang doi, luu so lieu vao SQLite va danh dau `is_alert=true` khi gia tri vuot `alert_threshold`.
- Worker ghi su kien canh bao vao `alert_outbox` cung transaction voi so lieu. Outbox publisher gui su kien qua RabbitMQ fanout exchange `sensor.alerts` va thu lai neu broker chua san sang.
- Dashboard truy van danh sach cam bien, so lieu moi nhat va lich su theo khoang thoi gian.
- Moi API instance nhan canh bao tu mot queue rieng bind vao `sensor.alerts`, sau do broadcast cho cac client WebSocket `/ws/alerts` dang ket noi. RabbitMQ fanout gui moi su kien den cac API instance, khong phai load-balance giua chung.

## Chay ung dung

Can Python va Docker. Cai dependencies va khoi dong RabbitMQ:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker run --rm -p 5672:5672 rabbitmq:management
```

Mo cac terminal rieng, chay API va worker:

```powershell
.\.venv\Scripts\python.exe -m uvicorn main:app --reload
```

```powershell
.\.venv\Scripts\python.exe -m monitor_worker
```

Tuy chon: mo terminal thu ba de gui so lieu gia lap:

```powershell
.\.venv\Scripts\python.exe sensor_simulator.py
```

Mac dinh API va worker cung dung `iot_monitor.db`. Co the cau hinh bang bien moi truong `DATABASE_PATH`; URL broker co the doi bang `RABBITMQ_URL`.

Alert consumer chi ket noi RabbitMQ khi co client WebSocket dau tien. Queue mac dinh la `sensor.alerts.notifications.<hostname>`. Neu chay nhieu API process/instance tren cung mot host, dat `ALERT_QUEUE_NAME` khac nhau cho tung process de moi process nhan duoc moi canh bao.

## API

- `POST /sensors`: dang ky cam bien; can `name`, `sensor_type`, `unit`, `alert_threshold`, tuy chon `location`.
- `POST /sensors/{id}/readings`: gui `value` va tuy chon `measured_at`. So lieu duoc xep hang doi, khong ghi truc tiep tu API.
- `GET /sensors`: danh sach cam bien.
- `GET /sensors/{id}/readings/latest`: so lieu moi nhat; tra `404` neu cam bien chua co so lieu.
- `GET /sensors/{id}/readings`: lich su, sap xep moi nhat truoc; ho tro `start_time`, `end_time` (bao gom ca hai moc), `limit` (1-1000) va `offset`.
- `WS /ws/alerts`: nhan JSON canh bao qua RabbitMQ fanout, bao gom `id` so do, cam bien, gia tri, nguong va thoi diem do. Chi client dang ket noi nhan canh bao realtime; lich su van duoc tra cuu tu SQLite. Neu RabbitMQ khong kha dung, server dong ket noi voi ma `1013`.

Thoi gian duoc chuan hoa ve UTC. Truong `is_alert` la `true` khi `value > alert_threshold`; gia tri bang nguong khong kich hoat canh bao.

Outbox dam bao canh bao da ghi database se duoc thu gui lai neu RabbitMQ tam thoi khong kha dung. Publisher confirms cung co the tao ban tin lap neu worker dung sau khi broker nhan tin nhung truoc khi outbox duoc danh dau; client co the dung `id` de loai ban tin trung. SQLite phu hop cho demo mot may; khi trien khai nhieu may, nen thay bang database server dung chung.

## Kiem thu

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```
