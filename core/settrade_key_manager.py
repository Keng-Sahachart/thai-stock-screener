#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : settrade_key_manager.py
LOCATION    : core/
DESCRIPTION : ศูนย์กลางจัดการ Settrade Open API Key (app_id, app_secret)
              - อัปเดตค่าลงไฟล์ .env อย่างปลอดภัยโดยรักษาคอมเมนต์และค่าอื่นไว้ครบถ้วน
              - ทดสอบการเชื่อมต่อ Settrade API จริงก่อนบันทึก
              - จัดการวันหมดอายุของ API Key และระบบแจ้งเตือนเมื่อใกล้หมดอายุ
==============================================================================
"""

import os
import re
import json
import html
from datetime import date, datetime
from pathlib import Path
from dotenv import load_dotenv
from settrade_v2 import Investor

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT_DIR / ".env"
CONFIG_PATH = ROOT_DIR / "config" / "bot_config.json"

DEFAULT_WARN_DAYS = [30, 14, 7, 3, 2, 1, 0]


def _load_bot_config() -> dict:
    if not CONFIG_PATH.exists():
        return {}
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _save_bot_config(cfg: dict) -> None:
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=4, ensure_ascii=False)


def mask_secret(value: str, show_start: int = 4, show_end: int = 4) -> str:
    """ปิดบังรหัสลับสำหรับแสดงผลใน Telegram"""
    if not value:
        return "(ยังไม่ได้ตั้งค่า)"
    val = str(value).strip()
    if len(val) <= show_start + show_end:
        return "*" * len(val)
    return f"{val[:show_start]}{'*' * min(8, len(val) - show_start - show_end)}{val[-show_end:]}"


def parse_expiry_date(date_str: str) -> date:
    """
    แปลงข้อความวันที่หมดอายุเป็น date object (ค.ศ.)
    รองรับ:
      - YYYY-MM-DD, YYYY/MM/DD (เช่น 2027-03-15)
      - DD/MM/YYYY, DD-MM-YYYY (เช่น 15/03/2027 หรือ พ.ศ. 15/03/2570)
    """
    raw = str(date_str).strip()
    if not raw:
        raise ValueError("กรุณาระบุวันที่หมดอายุ")

    parts = re.split(r"[-/]", raw)
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError("รูปแบบวันที่ไม่ถูกต้อง (รองรับ DD/MM/YYYY เช่น 15/03/2027 หรือ 2027-03-15)")

    p0, p1, p2 = int(parts[0]), int(parts[1]), int(parts[2])
    if len(parts[0]) == 4:
        year, month, day = p0, p1, p2
    elif len(parts[2]) == 4:
        day, month, year = p0, p1, p2
    else:
        raise ValueError("กรุณาระบุปี 4 หลัก (เช่น DD/MM/YYYY หรือ YYYY-MM-DD)")

    # รองรับปี พ.ศ. (เช่น 2569, 2570) โดยแปลงเป็น ค.ศ. อัตโนมัติ
    if year > 2400:
        year -= 543

    return date(year, month, day)


def format_thai_date(d: date) -> str:
    """จัดรูปแบบวันที่ให้อ่านง่ายทั้ง ค.ศ. และ พ.ศ."""
    return f"{d.strftime('%d/%m/%Y')} (พ.ศ. {d.year + 543})"


def test_settrade_connection(app_id: str = None, app_secret: str = None) -> tuple[bool, str, dict]:
    """
    ทดสอบเชื่อมต่อ Settrade Open API จริง (MarketData + Equity Account Info)
    คืนค่า (success, message, details)
    """
    import initialApp as cfg

    use_id = (app_id if app_id is not None else cfg.args_Investor.get("app_id")) or ""
    use_secret = (app_secret if app_secret is not None else cfg.args_Investor.get("app_secret")) or ""

    if not use_id.strip() or not use_secret.strip():
        return False, "ไม่พบ app_id หรือ app_secret", {}

    try:
        investor = Investor(
            app_id=use_id.strip(),
            app_secret=use_secret.strip(),
            broker_id=cfg.args_Investor.get("broker_id", "023"),
            app_code=cfg.args_Investor.get("app_code", "ALGO_EQ"),
            is_auto_queue=cfg.args_Investor.get("is_auto_queue", False),
        )
        market = investor.MarketData()
        quote = market.get_quote_symbol("PTT")
        if not isinstance(quote, dict) or not quote.get("symbol"):
            return False, "เชื่อมต่อได้แต่ไม่ได้รับข้อมูล MarketData จาก Settrade", {}

        details = {
            "ptt_last": quote.get("last"),
            "market_status": quote.get("marketStatus"),
        }

        acc_no = (os.getenv("account_no") or os.getenv("ACCOUNT_NO") or "").strip()
        if acc_no:
            equity = investor.Equity(account_no=acc_no)
            acc_info = equity.get_account_info()
            if isinstance(acc_info, dict):
                details["line_available"] = acc_info.get("lineAvailable")
                details["cash_balance"] = acc_info.get("cashBalance")
                details["can_buy"] = acc_info.get("canBuy")
                details["can_sell"] = acc_info.get("canSell")

        return True, "เชื่อมต่อ Settrade API สำเร็จ", details
    except Exception as e:
        return False, f"{type(e).__name__}: {e}", {}


def _upsert_env_vars(updates: dict[str, str]) -> None:
    """อัปเดตตัวแปรใน .env โดยคงบรรทัดอื่นและคอมเมนต์เดิมไว้ทั้งหมด"""
    lines = []
    if ENV_PATH.exists():
        with open(ENV_PATH, "r", encoding="utf-8") as f:
            lines = f.read().splitlines()

    remaining = dict(updates)
    new_lines = []
    key_pattern = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=")

    for line in lines:
        m = key_pattern.match(line)
        if m and m.group(1) in remaining:
            k = m.group(1)
            val = remaining.pop(k)
            new_lines.append(f'{k}="{val}"')
        else:
            new_lines.append(line)

    for k, val in remaining.items():
        new_lines.append(f'{k}="{val}"')

    with open(ENV_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(new_lines) + "\n")


def update_settrade_keys(app_id: str, app_secret: str) -> None:
    """บันทึก app_id / app_secret ใหม่ลง .env และอัปเดตใน Memory ทันที"""
    clean_id = app_id.strip()
    clean_secret = app_secret.strip()
    _upsert_env_vars({"app_id": clean_id, "app_secret": clean_secret})

    os.environ["app_id"] = clean_id
    os.environ["app_secret"] = clean_secret
    load_dotenv(dotenv_path=ENV_PATH, override=True)

    import initialApp as cfg
    cfg.reload_investor_args()


def get_api_expiry_config() -> dict:
    """อ่านการตั้งค่าวันหมดอายุของ Settrade API Key จาก bot_config.json"""
    cfg = _load_bot_config()
    sec = cfg.get("settrade_api", {})
    return {
        "expire_date": sec.get("expire_date"),
        "warn_days": sec.get("warn_days", DEFAULT_WARN_DAYS),
        "last_warned_date": sec.get("last_warned_date"),
        "updated_at": sec.get("updated_at"),
    }


def set_api_expiry_date(exp_date: date) -> dict:
    """บันทึกวันหมดอายุของ Settrade API Key และรีเซ็ตสถานะการแจ้งเตือน"""
    cfg = _load_bot_config()
    sec = cfg.get("settrade_api", {})
    sec["expire_date"] = exp_date.isoformat()
    if "warn_days" not in sec or not isinstance(sec["warn_days"], list):
        sec["warn_days"] = list(DEFAULT_WARN_DAYS)
    sec["last_warned_date"] = None
    sec["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cfg["settrade_api"] = sec
    _save_bot_config(cfg)
    return sec


def set_last_warned_date(warn_date: date) -> None:
    """บันทึกวันที่ส่งแจ้งเตือนล่าสุด เพื่อไม่ให้แจ้งซ้ำในวันเดียวกัน"""
    cfg = _load_bot_config()
    sec = cfg.get("settrade_api", {})
    sec["last_warned_date"] = warn_date.isoformat()
    cfg["settrade_api"] = sec
    _save_bot_config(cfg)


def get_api_key_status(today: date = None) -> dict:
    """สรุปสถานะปัจจุบันของ Settrade API Key และวันหมดอายุ"""
    if today is None:
        today = date.today()

    import initialApp as cfg
    app_id = cfg.args_Investor.get("app_id") or os.getenv("app_id") or ""
    broker_id = cfg.args_Investor.get("broker_id", "023")
    app_code = cfg.args_Investor.get("app_code", "ALGO_EQ")
    acc_no = os.getenv("account_no") or os.getenv("ACCOUNT_NO") or ""

    exp_cfg = get_api_expiry_config()
    exp_str = exp_cfg.get("expire_date")
    exp_date = None
    days_remaining = None
    severity = "UNSET"
    status_text = "⚪ ยังไม่ได้ตั้งวันหมดอายุ"

    if exp_str:
        try:
            exp_date = date.fromisoformat(str(exp_str).strip())
            days_remaining = (exp_date - today).days
            if days_remaining < 0:
                severity = "EXPIRED"
                status_text = f"❌ หมดอายุแล้ว {abs(days_remaining)} วัน!"
            elif days_remaining == 0:
                severity = "EXPIRES_TODAY"
                status_text = "🚨 หมดอายุวันนี้!"
            elif days_remaining <= 3:
                severity = "CRITICAL"
                status_text = f"🔴 ใกล้หมดอายุวิกฤต (เหลือ {days_remaining} วัน)"
            elif days_remaining <= 7:
                severity = "WARNING"
                status_text = f"🟠 ใกล้หมดอายุ (เหลือ {days_remaining} วัน)"
            elif days_remaining <= 30:
                severity = "NOTICE"
                status_text = f"🟡 แจ้งเตือนล่วงหน้า (เหลือ {days_remaining} วัน)"
            else:
                severity = "OK"
                status_text = f"🟢 ปกติ (เหลือ {days_remaining} วัน)"
        except ValueError:
            severity = "INVALID"
            status_text = f"⚠️ รูปแบบวันหมดอายุไม่ถูกต้อง: {exp_str}"

    return {
        "app_id_masked": mask_secret(app_id),
        "broker_id": broker_id,
        "app_code": app_code,
        "account_no_masked": mask_secret(acc_no, show_start=3, show_end=3) if acc_no else "(ไม่ได้ระบุ)",
        "expire_date": exp_date,
        "expire_date_thai": format_thai_date(exp_date) if exp_date else None,
        "days_remaining": days_remaining,
        "severity": severity,
        "status_text": status_text,
        "warn_days": exp_cfg.get("warn_days", DEFAULT_WARN_DAYS),
        "last_warned_date": exp_cfg.get("last_warned_date"),
        "updated_at": exp_cfg.get("updated_at"),
    }


def should_send_expiry_alert(today: date = None) -> tuple[bool, dict]:
    """ตรวจสอบว่าวันนี้ควรส่งข้อความเตือนวันหมดอายุหรือไม่"""
    if today is None:
        today = date.today()

    status = get_api_key_status(today=today)
    days_rem = status.get("days_remaining")
    if days_rem is None:
        return False, status

    if status.get("last_warned_date") == today.isoformat():
        return False, status

    warn_days = set(int(x) for x in status.get("warn_days", DEFAULT_WARN_DAYS))
    # หากเหลือน้อยกว่าหรือเท่ากับ 3 วัน หรือหมดอายุแล้ว ให้เตือนทุกวัน
    if days_rem <= 3 or days_rem in warn_days:
        return True, status

    return False, status


def build_expiry_alert_message(status: dict) -> str:
    """สร้างข้อความแจ้งเตือนวันหมดอายุ Settrade API Key สำหรับส่งเข้า Telegram"""
    exp_thai = status.get("expire_date_thai") or "-"
    return (
        f"⚠️ <b>[แจ้งเตือนอายุ Settrade API Key]</b>\n"
        f"• สถานะ: <b>{html.escape(status['status_text'])}</b>\n"
        f"• App ID: <code>{html.escape(status['app_id_masked'])}</code>\n"
        f"• วันหมดอายุ: <code>{html.escape(exp_thai)}</code>\n\n"
        f"💡 <b>วิธีเปลี่ยน API Key ผ่าน Telegram:</b>\n"
        f"<code>/set_api_key &lt;APP_ID&gt; &lt;APP_SECRET&gt; &lt;วันหมดอายุ&gt;</code>\n"
        f"<i>ตัวอย่าง: /set_api_key MyAppId MySecret 15/03/2027</i>\n"
        f"หรือต่ออายุเฉพาะวันที่: <code>/set_api_expire 15/03/2027</code>"
    )


def check_and_notify_api_expiry(today: date = None) -> bool:
    """ตรวจสอบและส่งแจ้งเตือนวันหมดอายุเข้า Telegram (ใช้ใน Scheduler)"""
    if today is None:
        today = date.today()

    should_warn, status = should_send_expiry_alert(today=today)
    if not should_warn:
        return False

    from core.job_notifier import send_system_alert_sync
    msg = build_expiry_alert_message(status)
    send_system_alert_sync(msg)
    set_last_warned_date(today)
    return True
