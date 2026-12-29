# MQTT Hub

Dashboard realtime + rule engine cho cảm biến ESP32 (Flask + SQLite + paho-mqtt).

## Cài đặt trên Raspberry Pi (Bookworm)

    scp -r mqtt_hub pi@11.168.50.174:~/
    ssh pi@11.168.50.174
    cd ~/mqtt_hub
    python3 -m venv venv
    venv/bin/pip install -r requirements.txt
    venv/bin/python app.py

Mở http://11.168.50.174:5055

## Chạy tự động khi khởi động

Sửa `User` và đường dẫn trong `mqtt-hub.service` cho đúng, rồi:

    sudo cp mqtt-hub.service /etc/systemd/system/
    sudo systemctl daemon-reload
    sudo systemctl enable --now mqtt-hub
    journalctl -u mqtt-hub -f

## Biến môi trường

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| MQTT_HOST / MQTT_PORT | localhost / 1883 | Địa chỉ broker |
| MQTT_USER / MQTT_PASS | (trống) | Tài khoản broker nếu có |
| PORT | 5055 | Cổng web |
| APP_USER / APP_PASS | (trống) | Bật đăng nhập Basic cho trang web |
| DB_PATH | ./data.db | Đường dẫn file SQLite |

## Test khi chưa có ESP32

    mosquitto_pub -h localhost -t home/test/temperature -m 31
    mosquitto_pub -h localhost -t home/test/rain -m 1
    mosquitto_sub -h localhost -t 'home/#' -v

## Cách rule hoạt động

- Mỗi khi có tin nhắn MQTT mới (và mỗi giây) app đánh giá lại các rule đang bật.
- Điều kiện thiếu dữ liệu hoặc dữ liệu quá cũ cho kết quả "không xác định": rule không đổi trạng thái.
- Ngoài khung giờ/ngày áp dụng, rule được coi là "sai".
- Chỉ publish khi trạng thái đổi (đúng <-> sai). Sau khi khởi động hoặc sửa rule, trạng thái hiện tại được gửi một lần để đồng bộ.
- "Giữ ổn định": trạng thái mới phải kéo dài liên tục N giây mới kích hoạt.
- Giá trị ON/OFF/true/false khi so sánh số được hiểu là 1/0.

## Quy tắc theo thời gian

- **Hẹn giờ thuần**: không thêm điều kiện nào, chỉ đặt khung giờ/ngày. Trong khung giờ app gửi giá trị "đúng", hết khung giờ gửi giá trị "sai".
- **Tự đổi sau N giây**: sau khi gửi giá trị "đúng", app tự gửi giá trị "sai" sau N giây dù điều kiện còn đúng. Rule chỉ kích hoạt lại khi điều kiện chuyển sang sai rồi đúng lại.
