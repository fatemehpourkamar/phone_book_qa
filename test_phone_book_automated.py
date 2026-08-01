# -*- coding: utf-8 -*-
"""
test_phone_book_automated.py
=============================
مجموعه تست خودکار (Automated Test Suite) پروژهٔ دفترچه تلفن تحت شبکه (ZeroMQ Client/Server).

نحوهٔ اجرا
----------
1) نصب پیش‌نیازها (روی محیطی مستقل توصیه می‌شود):
       pip install pytest pyzmq gevent peewee bcrypt

2) این فایل را کنار پوشهٔ سورس پروژه (پوشه‌ای که server.py، client.py و core/ در آن است) قرار دهید،
   یا مسیر آن را با متغیر محیطی PHONE_BOOK_SRC مشخص کنید:
       PHONE_BOOK_SRC=/path/to/phon_book pytest test_phone_book_automated.py -v

3) اجرای تست‌ها:
       pytest test_phone_book_automated.py -v

طراحی
------
- هر تستِ نیازمند «سرور تازه» (Fresh Server / دیتابیس خالی) یک نسخهٔ مستقل از سورس سرور را در یک
  دایرکتوری موقت (tmp_path) کپی کرده و آن را با یک پورت اختصاصی (تا از تداخل بین تست‌ها جلوگیری شود)
  به عنوان یک Subprocess جدا اجرا می‌کند. این کار دقیقاً معادل «python server.py --port X --ip 127.0.0.1» است.
- ارتباط با سرور از طریق تابع کمکی send_commands() انجام می‌شود که رفتار client.py واقعی
  (REQ socket که bind می‌کند — طبق معماری فعلی پروژه، نقش Bind/Connect برعکسِ الگوی متداول ZeroMQ است،
  به BUG-09 در گزارش مراجعه شود) را با یک Timeout ایمن (برای جلوگیری از هنگ‌کردن سوییت تست) شبیه‌سازی می‌کند.
  توجه: خود client.py تولیدی پروژه این Timeout را ندارد؛ نبود آن به‌عنوان BUG-08 گزارش شده است.
- بسیاری از تست‌های زیر عمداً یک «باگ تأییدشده» را بازتولید می‌کنند. این تست‌ها با marker
  pytest.mark.xfail (strict=True) علامت‌گذاری شده‌اند: یعنی «شکست فعلی مورد انتظار است».
  اگر تیم توسعه باگ را رفع کند، این تست‌ها XPASS می‌شوند و pytest آن را به‌صورت خطا (Failure) گزارش
  می‌کند تا تیم QA متوجه شود کد تغییر کرده و باید مارکر xfail را حذف/به‌روزرسانی کند
  (این یک الگوی استاندارد برای Regression Suite است).
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
import zmq

# ---------------------------------------------------------------------------
# تنظیمات محیط اجرا
# ---------------------------------------------------------------------------

# مسیر سورس پروژه (پوشه‌ای شامل server.py / client.py / core/). در صورت نیاز از متغیر
# محیطی PHONE_BOOK_SRC استفاده کنید.
DEFAULT_SRC_CANDIDATES = [
    os.environ.get("PHONE_BOOK_SRC", ""),
    str(Path(__file__).parent / "phon_book"),
    str(Path(__file__).parent),
]

def _find_src_dir():
    for cand in DEFAULT_SRC_CANDIDATES:
        if not cand:
            continue
        p = Path(cand)
        if (p / "server.py").exists() and (p / "core").exists():
            return p
    pytest.skip(
        "سورس پروژه (server.py و core/) پیدا نشد. لطفاً متغیر محیطی PHONE_BOOK_SRC را "
        "به مسیر پوشهٔ phon_book تنظیم کنید."
    )

SRC_DIR = _find_src_dir() if "--collect-only" not in sys.argv else None

RECV_TIMEOUT_MS = 8000   # Timeout ایمن سمت تست (نه بخشی از کد تولیدی پروژه — به BUG-08 مراجعه شود)
SERVER_BOOT_WAIT_SEC = 1.5

_next_port = [9500]


def _free_port():
    """
    یک پورت آزاد در بازهٔ ۱۰۰۰..۹۹۹۷ برمی‌گرداند تا تست‌ها با هم تداخل نکنند.

    نکته/باگ مهم (BUG-13، رجوع به گزارش): هم server.py و هم client.py حاوی این خط هستند:
        if options.port in range(1000, 9998): port = options.port
    یعنی هر پورتی خارج از بازهٔ ۱۰۰۰ تا ۹۹۹۷ (شامل هر مقدار >= 9998) به‌طور کاملاً بی‌صدا
    نادیده گرفته شده و مقدار پیش‌فرض ۹۰۹۰ به‌جای آن استفاده می‌شود — بدون هیچ پیام هشدار.
    اگر این فیکسچر پورتی خارج از این بازه انتخاب کند، Server واقعاً روی پورت دیگری (۹۰۹۰)
    اجرا می‌شود و کل ارتباط برای همیشه Hang می‌کند. به همین دلیل اینجا عمداً محدودهٔ
    ۱۰۰۰..۹۹۹۷ رعایت شده است.
    """
    while True:
        port = _next_port[0]
        _next_port[0] += 1
        if not (1000 <= port < 9998):
            _next_port[0] = 1000
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) != 0:
                return port


class PhoneBookServer:
    """راه‌انداز و مدیریت یک نمونهٔ مستقل و جدا (Fresh) از server.py به عنوان Subprocess."""

    def __init__(self, tmp_path: Path, port: int = None):
        self.work_dir = tmp_path / "srv"
        self.work_dir.mkdir(parents=True, exist_ok=True)
        shutil.copytree(SRC_DIR / "core", self.work_dir / "core")
        shutil.copy(SRC_DIR / "server.py", self.work_dir / "server.py")
        self.port = port or _free_port()
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            [sys.executable, "server.py", "--port", str(self.port), "--ip", "127.0.0.1"],
            cwd=self.work_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        time.sleep(SERVER_BOOT_WAIT_SEC)
        return self

    def is_alive(self):
        return self.proc is not None and self.proc.poll() is None

    def read_output(self):
        """خروجی/تریس‌بک پردازهٔ سرور را می‌خواند (فقط پس از توقف پردازه قابل خواندن کامل است)."""
        if self.proc and self.proc.stdout:
            try:
                return self.proc.stdout.read()
            except Exception:
                return ""
        return ""

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()


@pytest.fixture
def server(tmp_path):
    """
    فیکسچر «سرور تازه»: یک سرور با دیتابیس کاملاً خالی برای هر تست فراهم می‌کند.
    """
    srv = PhoneBookServer(tmp_path).start()
    yield srv
    srv.stop()


def send_commands(port, commands, timeout_ms=RECV_TIMEOUT_MS):
    """
    شبیه‌سازی client.py واقعی: یک REQ socket که روی tcp://127.0.0.1:<port> بایند می‌شود،
    آرایهٔ commands را ارسال کرده و منتظر پاسخ JSON می‌ماند.

    برخلاف client.py تولیدی، اینجا RCVTIMEO تنظیم شده تا در صورت کرش/عدم پاسخ سرور
    (که طبق BUG-01/BUG-08 محتمل است)، تست به جای Hang ابدی، با یک خطای مشخص شکست بخورد.

    Returns:
        (ok: bool, payload): اگر ok=True، payload پاسخ JSON پارس‌شدهٔ سرور است.
                              اگر ok=False، payload پیام خطای Timeout ارتباطی است.
    """
    ctx = zmq.Context()
    s = ctx.socket(zmq.REQ)
    s.setsockopt(zmq.RCVTIMEO, timeout_ms)
    s.setsockopt(zmq.LINGER, 0)
    try:
        s.bind(f"tcp://127.0.0.1:{port}")
        s.send_json(commands)
        try:
            raw = s.recv_json()
        except zmq.error.Again:
            return False, "TIMEOUT: پاسخی از سرور در بازهٔ زمانی مشخص دریافت نشد (سرور کرش کرده یا پاسخ نمی‌دهد)"
        # سرور موفق، خروجی را با json.dumps دوباره Serialize می‌کند (رجوع به server.py: s.send_json(json.dumps(out)))
        if isinstance(raw, str):
            try:
                return True, json.loads(raw)
            except json.JSONDecodeError:
                return True, raw
        return True, raw
    finally:
        s.close(0)
        ctx.term()


def cmd(command_name, **parameters):
    return {"command_name": command_name, "parameters": parameters}


def result_of(payload, command_name, index=0):
    """از پاسخ آرایه‌ای سرور، نتیجهٔ یک دستور مشخص را استخراج می‌کند."""
    matches = [item for item in payload if item.get("command_name") == command_name]
    return matches[index]["result"]


# ===========================================================================
# ۱) سناریوهای مسیر خوشحال (Happy Path) — GEN / SU / SI / APU / RPU / EPU / GAPU / GPBN / GPBNu / APN
# ===========================================================================

class TestHappyPath:
    """این کلاس تست‌های PASS شده (مسیر خوشحال) را پوشش می‌دهد — معادل موارد تست *-01 در Excel."""

    def test_GEN01_SU01_signup_success(self, server):
        ok, payload = send_commands(server.port, [cmd("sign_up", username="fatemeh", password="fatemeh123",
                                                        email="fatemeh@test.com")])
        assert ok, payload
        assert "added successfully" in result_of(payload, "sign_up")

    def test_SI01_signin_success(self, server):
        ok, payload = send_commands(server.port, [
            cmd("sign_up", username="fatemeh", password="fatemeh123", email="fatemeh@test.com"),
            cmd("sign_in", username="fatemeh", password="fatemeh123"),
        ])
        assert ok, payload
        assert "signed in successfully" in result_of(payload, "sign_in")

    def test_APU01_APU02_add_phone_user_success(self, server):
        ok, payload = send_commands(server.port, [
            cmd("sign_up", username="init", password="x", email="x@x.com"),  # جداول را می‌سازد (رجوع به BUG-05)
            cmd("add_phone_user", username="user1", phone_number="2653112"),
            cmd("add_phone_user", username="user2", phone_number="0912000000", explanation="دوست"),
        ])
        assert ok, payload
        assert "user1 added successfully" in result_of(payload, "add_phone_user", 0)
        assert "user2 added successfully" in result_of(payload, "add_phone_user", 1)

    def test_GEN06_full_batch_from_sample_commands(self, server):
        """معادل GEN-06 / EPU-01 / GAPU-02 / GAPU-03 / GPBN-01 / GPBNu-01 / APN-01 / RPU-01."""
        commands = [
            cmd("sign_up", username="admin", password="admin", email="admin@example.com"),
            cmd("sign_in", username="admin", password="admin"),
            cmd("add_phone_user", username="user1", phone_number="2653112"),
            cmd("get_phone_user_by_name", username="user1"),
            cmd("add_phone_number", username="user1", phone_number="44653112"),
            cmd("edit_phone_user", username="user1", phone_number="44653112",
                new_phone_number="66056477", new_username="user2"),
            cmd("get_all_phone_users"),
            cmd("get_phone_user_by_name", username="user2"),
            cmd("get_phone_user_by_number", phone_number="2653112"),
            cmd("remove_phone_user", username="user2"),
        ]
        ok, payload = send_commands(server.port, commands)
        assert ok, payload
        assert result_of(payload, "get_phone_user_by_name", 0) == {
            "name": "user1", "phone_numbers": ["2653112"]
        }
        assert "registerd successfuly" in result_of(payload, "add_phone_number")
        assert "updated successfully" in result_of(payload, "edit_phone_user")
        all_users = result_of(payload, "get_all_phone_users")
        assert len(all_users) == 1
        assert sorted(all_users[0]["phone_number"]) == sorted(["2653112", "66056477"])
        assert result_of(payload, "get_phone_user_by_name", 1) == {
            "name": "user2", "phone_numbers": ["2653112", "66056477"]
        }
        assert result_of(payload, "get_phone_user_by_number") == {
            "name": "user2", "phone_numbers": ["2653112", "66056477"]
        }
        assert "removed successfully" in result_of(payload, "remove_phone_user")


# ===========================================================================
# ۲) سناریوهای بازتولید باگ‌های تأییدشده — به شناسهٔ BUG-xx در گزارش/Excel مراجعه شود
# ===========================================================================

class TestConfirmedBugs:
    """
    هر تست این کلاس، یک باگ واقعی و بازتولیدشده روی نسخهٔ فعلی کد را نشان می‌دهد.
    xfail(strict=True) یعنی: «انتظار شکست داریم؛ اگر تست ناگهان PASS شد، یعنی رفتار تغییر کرده
    و این یک XPASS غیرمنتظره است که باید توسط تیم QA بررسی شود.»
    """

    @pytest.mark.xfail(reason="BUG-02 / BUG-01: sign_up با username تکراری سرور را کرش می‌کند", strict=True)
    def test_BUG02_duplicate_signup_crashes_server(self, server):
        ok1, payload1 = send_commands(server.port, [
            cmd("sign_up", username="admin", password="admin", email="a@a.com")
        ])
        assert ok1, payload1
        ok2, payload2 = send_commands(server.port, [
            cmd("sign_up", username="admin", password="admin2", email="b@b.com")
        ])
        # انتظار درست: پیام خطای «نام تکراری» و سرور هم‌چنان زنده بماند
        assert ok2, payload2
        assert server.is_alive(), (
            "سرور پس از ثبت‌نام تکراری از کار افتاد (BUG-02). خروجی سرور:\n" + server.read_output()
        )
        assert "already" in str(result_of(payload2, "sign_up")).lower() or "تکراری" in str(
            result_of(payload2, "sign_up"))

    @pytest.mark.xfail(reason="BUG-03 / BUG-01: ورود با رمز اشتباه، سرور را به‌صورت پنهان کرش می‌کند", strict=True)
    def test_BUG03_wrong_password_crashes_server(self, server):
        send_commands(server.port, [cmd("sign_up", username="fatemeh", password="right_pw", email="f@f.com")])
        ok, payload = send_commands(server.port, [cmd("sign_in", username="fatemeh", password="WRONG")])
        assert ok, payload
        time.sleep(0.5)  # فرصت کوتاه برای این‌که پردازهٔ سرور واقعاً از کار بیفتد
        assert server.is_alive(), (
            "سرور پس از پاسخ‌دادن «password is wrong» بلافاصله کرش کرد (BUG-03 - Silent Crash). "
            "خروجی سرور:\n" + server.read_output()
        )

    @pytest.mark.xfail(reason="BUG-04 / BUG-01: ورود با کاربر ناموجود پیام خطای Tuple خام برمی‌گرداند + کرش سرور",
                        strict=True)
    def test_BUG04_signin_nonexistent_user_returns_clean_message(self, server):
        ok, payload = send_commands(server.port, [cmd("sign_in", username="ghost_user", password="x")])
        assert ok, payload
        msg = str(result_of(payload, "sign_in"))
        # رفتار فعلی و نادرست: "('User ghost_user does not exist', 'check_password')"
        assert "(" not in msg and "'" not in msg, f"پیام خطا به‌جای رشتهٔ تمیز، Tuple خام پایتون است: {msg!r}"
        assert server.is_alive(), "سرور پس از پاسخ به ورود کاربر ناموجود کرش کرد (BUG-04)."

    @pytest.mark.xfail(reason="BUG-05: add_phone_user پیش از هر sign_up/sign_in با «no such table» کرش می‌کند",
                        strict=True)
    def test_BUG05_phone_book_ops_work_without_prior_auth(self, server):
        # عمداً هیچ sign_up/sign_in ای پیش از این ارسال نمی‌شود
        ok, payload = send_commands(server.port, [cmd("add_phone_user", username="sara", phone_number="0912111")])
        assert ok, payload
        assert "added successfully" in result_of(payload, "add_phone_user")
        assert server.is_alive(), (
            "سرور با خطای 'no such table' کرش کرد چون جداول هرگز ساخته نشدند (BUG-05). "
            "خروجی سرور:\n" + server.read_output()
        )

    @pytest.mark.xfail(reason="BUG-06: edit_phone_user بدون کلید new_phone_number باید طبق PRD کار کند، "
                               "ولی KeyError می‌دهد", strict=True)
    def test_BUG06_edit_phone_user_optional_field_per_prd(self, server):
        send_commands(server.port, [
            cmd("sign_up", username="init", password="x", email="x@x.com"),
            cmd("add_phone_user", username="sara", phone_number="0912111"),
        ])
        # طبق سند پروژه، new_phone_number باید اختیاری باشد — کلید آن اصلاً ارسال نمی‌شود
        ok, payload = send_commands(server.port, [
            {"command_name": "edit_phone_user",
             "parameters": {"username": "sara", "phone_number": "0912111", "new_username": "sara2"}}
        ])
        assert ok, payload
        assert "updated successfully" in result_of(payload, "edit_phone_user")
        assert server.is_alive(), (
            "سرور با KeyError('new_phone_number') کرش کرد، درحالی‌که طبق PRD این فیلد اختیاری است (BUG-06). "
            "خروجی سرور:\n" + server.read_output()
        )

    @pytest.mark.xfail(reason="BUG-07: حذف مخاطب ناموجود پیام موفقیت کاذب برمی‌گرداند", strict=True)
    def test_BUG07_remove_nonexistent_user_reports_failure(self, server):
        send_commands(server.port, [cmd("sign_up", username="init", password="x", email="x@x.com")])
        ok, payload = send_commands(server.port, [cmd("remove_phone_user", username="no_such_user")])
        assert ok, payload
        msg = str(result_of(payload, "remove_phone_user"))
        assert "removed successfully" not in msg, (
            f"پیام موفقیت کاذب برای حذف کاربری که هرگز وجود نداشت دریافت شد: {msg!r} (BUG-07)"
        )

    @pytest.mark.xfail(reason="BUG-08: client.py هیچ RCVTIMEO ای ندارد و برای همیشه Hang می‌کند", strict=True)
    def test_BUG08_client_script_has_receive_timeout(self):
        """
        این تست خودِ سورس client.py را از نظر وجود setsockopt(zmq.RCVTIMEO...) بررسی می‌کند.
        (بررسی ایستا به‌جای اجرای واقعی، چون تکرار Hang واقعی در CI مطلوب نیست.)
        """
        client_source = (SRC_DIR / "client.py").read_text(encoding="utf-8")
        assert "RCVTIMEO" in client_source, (
            "client.py هیچ Timeout ای برای recv_json تنظیم نمی‌کند؛ در صورت عدم پاسخ سرور، "
            "کلاینت برای همیشه Block می‌ماند (BUG-08)."
        )

    @pytest.mark.xfail(reason="BUG-01/GEN-05: فایل samples/signup.json که Array نیست باید کنترل‌شده مدیریت شود",
                        strict=True)
    def test_GEN05_non_array_payload_is_handled_gracefully(self, server):
        # samples/signup.json در پروژهٔ اصلی یک Object تکی است نه یک Array؛ اینجا شبیه‌سازی می‌شود
        single_object_payload = {"command_name": "sign_up",
                                  "parameters": {"username": "fatemeh", "password": "fatemeh",
                                                 "email": "fatemeh@dshasin.net"}}
        ok, payload = send_commands(server.port, single_object_payload)
        assert ok, payload
        time.sleep(0.5)  # فرصت کوتاه برای این‌که پردازهٔ سرور واقعاً از کار بیفتد (رفع Race Condition)
        assert server.is_alive(), (
            "سرور هنگام دریافت یک Payload که Array نیست، کرش کرد (GEN-05). خروجی سرور:\n" + server.read_output()
        )


# ===========================================================================
# ۳) سناریوهای عمومی اتصال (Connection-level) — نمونه‌ای برای اجرای خودکار
# ===========================================================================

class TestConnectionLevel:

    def test_GEN02_client_reports_error_for_missing_file(self, tmp_path):
        """بررسی می‌کند خود client.py برای فایل ناموجود، ValidationFailure واضح می‌دهد (بدون نیاز به سرور)."""
        result = subprocess.run(
            [sys.executable, str(SRC_DIR / "client.py"), "--port", "1", "--file",
             str(tmp_path / "not_exist.json")],
            cwd=SRC_DIR, capture_output=True, text=True, timeout=15,
        )
        combined = (result.stdout or "") + (result.stderr or "")
        assert "does not exist" in combined or "Json file does not exist" in combined


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))