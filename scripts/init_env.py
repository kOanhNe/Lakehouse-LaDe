"""Tạo thông tin đăng nhập riêng cho Compose trên máy hiện tại."""
import secrets
from pathlib import Path

root = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    lines = (root / ".env.example").read_text(encoding="utf-8").splitlines()
    with (root / ".env").open("x", encoding="utf-8") as f:
        for line in lines:
            print(line + (secrets.token_hex(18) if line.endswith("=") else ""), file=f)
    print("Đã tạo .env cục bộ. Giữ tệp này cùng môi trường Docker của bạn.")
