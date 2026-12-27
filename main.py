import asyncio
import os
import json
import socket
from datetime import datetime, timedelta
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.tl.functions.channels import (
    InviteToChannelRequest,
    GetParticipantRequest,
    JoinChannelRequest
)
from telethon.errors import (
    FloodWaitError,
    UserPrivacyRestrictedError,
    UserAlreadyParticipantError
)

# ─── Config ───
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
ALLOWED_USER_ID = int(os.environ.get("ALLOWED_USER_ID", "0"))
SESSIONS_FILE = os.environ.get("SESSIONS_FILE", "sessions.json")


# ─── Session helpers ───
def load_sessions():
    try:
        if os.path.exists(SESSIONS_FILE):
            with open(SESSIONS_FILE, 'r') as f:
                return json.load(f)
    except Exception:
        pass
    return {}


def save_sessions(sessions):
    try:
        with open(SESSIONS_FILE, 'w') as f:
            json.dump(sessions, f, indent=2)
    except Exception as e:
        print(f"[!] خطأ في حفظ الجلسات: {e}")


# ─── Bot class ───
class TelegramControllerBot:
    def __init__(self):
        self.bot_client = None
        self.user_client = None
        self.target_entity = None
        self.source_entity = None
        self.active_users = []
        self.is_processing = False
        self.is_banned = False
        self.ban_end_time = None
        self.user_account_ready = False
        self.waiting_for = None
        self.phone_number = None
        self._tasks = []
        self.account_status = {}  # {phone: {"banned": bool, "ban_end": datetime}}

    def get_local_ip(self):
        try:
            return socket.gethostbyname(socket.gethostname())
        except Exception:
            return "غير معروف"

    # ─── Login flow ───
    async def login_with_phone(self, phone):
        sessions = load_sessions()
        if phone in sessions:
            self.user_client = TelegramClient(
                StringSession(sessions[phone]), API_ID, API_HASH
            )
            await self.user_client.connect()
            if await self.user_client.is_user_authorized():
                me = await self.user_client.get_me()
                self.user_account_ready = True
                return "cached", me
        self.user_client = TelegramClient(StringSession(), API_ID, API_HASH)
        await self.user_client.connect()
        try:
            await self.user_client.send_code_request(phone)
            self.phone_number = phone
            return "code", None
        except Exception as e:
            return False, str(e)

    async def complete_login(self, code):
        try:
            await self.user_client.sign_in(self.phone_number, code)
            self._save_current_session()
            me = await self.user_client.get_me()
            self.user_account_ready = True
            return True, me
        except Exception as e:
            if "Two-step" in str(e) or "2fa" in str(e).lower():
                return "2fa", None
            return False, str(e)

    async def complete_2fa(self, password):
        try:
            await self.user_client.sign_in(password=password)
            self._save_current_session()
            me = await self.user_client.get_me()
            self.user_account_ready = True
            return True, me
        except Exception as e:
            return False, str(e)

    def _save_current_session(self):
        session_string = self.user_client.session.save()
        sessions = load_sessions()
        sessions[self.phone_number] = session_string
        save_sessions(sessions)
        print(f"[✓] تم حفظ جلسة {self.phone_number}")

    async def _close_user_client(self):
        if self.user_client:
            try:
                await self.user_client.disconnect()
            except Exception:
                pass
            self.user_client = None
            self.user_account_ready = False

    # ─── Bot startup ───
    async def start_bot(self):
        self.bot_client = TelegramClient(StringSession(), API_ID, API_HASH)
        await self.bot_client.start(bot_token=BOT_TOKEN)
        me = await self.bot_client.get_me()
        print(f"[✓] البوت: @{me.username}")
        return True

    # ─── Group helpers ───
    async def extract_group(self, link):
        try:
            link = link.strip()
            if 't.me/' in link:
                username = link.split('t.me/')[-1].split('/')[0].split('?')[0]
            else:
                username = link.replace('@', '')
            entity = await self.user_client.get_entity(f'@{username}')
            try:
                await self.user_client(GetParticipantRequest(
                    channel=entity,
                    participant=await self.user_client.get_me()
                ))
            except Exception:
                await self.user_client(JoinChannelRequest(entity))
                await asyncio.sleep(2)
            return entity
        except Exception as e:
            print(f"[!] extract_group: {e}")
            return None

    async def collect_users(self):
        self.active_users = []
        try:
            messages = await self.user_client.get_messages(
                self.source_entity, limit=5000
            )
            user_ids = set()
            for msg in messages:
                if msg.sender_id and msg.sender_id > 0:
                    user_ids.add(msg.sender_id)
            self.active_users = list(user_ids)
            return self.active_users
        except Exception as e:
            print(f"[!] collect_users: {e}")
            return []

    async def add_members_fast(self):
        added, failed = 0, 0
        semaphore = asyncio.Semaphore(5)
        self._tasks = [
            asyncio.create_task(self._add_single(uid, semaphore))
            for uid in self.active_users
        ]
        total = len(self._tasks)
        completed = 0
        try:
            for coro in asyncio.as_completed(self._tasks):
                if not self.is_processing:
                    break
                try:
                    success, _, _ = await coro
                    completed += 1
                    if success:
                        added += 1
                    else:
                        failed += 1
                    if completed % 20 == 0 or completed == total:
                        try:
                            await self.bot_client.send_message(
                                ALLOWED_USER_ID,
                                f"📊 {completed}/{total} | ✅ {added} | ❌ {failed}"
                            )
                        except Exception:
                            pass
                except asyncio.CancelledError:
                    break
        except asyncio.CancelledError:
            pass
        # إلغاء الباقي
        for task in self._tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        return added, failed

    async def _add_single(self, user_id, semaphore):
        async with semaphore:
            try:
                user = await self.user_client.get_entity(user_id)
                await self.user_client(InviteToChannelRequest(
                    channel=self.target_entity,
                    users=[user]
                ))
                return True, user_id, None
            except FloodWaitError as e:
                self.is_banned = True
                self.ban_end_time = datetime.now() + timedelta(seconds=e.seconds)
                if self.phone_number:
                    self.account_status[self.phone_number] = {
                        "banned": True,
                        "ban_end": self.ban_end_time
                    }
                try:
                    await self.bot_client.send_message(
                        ALLOWED_USER_ID, f"⚠️ حظر {e.seconds}ث"
                    )
                except Exception:
                    pass
                await asyncio.sleep(e.seconds)
                self.is_banned = False
                return False, user_id, "flood"
            except UserPrivacyRestrictedError:
                return False, user_id, "privacy"
            except UserAlreadyParticipantError:
                return True, user_id, "exists"
            except Exception as e:
                return False, user_id, str(e)

    # ─── STOP حقيقي ───
    async def full_stop(self):
        self.is_processing = False
        self.is_banned = False
        self.ban_end_time = None
        self.waiting_for = None
        self.phone_number = None
        for task in self._tasks:
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        await self._close_user_client()
        self.target_entity = None
        self.source_entity = None
        self.active_users = []

    # ─── Buttons handler (يأخذ الأولوية) ───
    async def _handle_buttons(self, event, text):
        self.waiting_for = None

        if text == "➕ إضافة حساب":
            self.waiting_for = 'phone'
            await event.reply("📱 أدخل رقم الهاتف (+201234567890):")

        elif text == "👥 جميع الحسابات":
            sessions = load_sessions()
            if not sessions:
                await event.reply("❌ ما فيش جلسات محفوظة.")
                return
            lines = []
            for phone in sessions:
                st = self.account_status.get(phone, {})
                if st.get("banned") and st.get("ban_end"):
                    remaining = st["ban_end"] - datetime.now()
                    if remaining.total_seconds() > 0:
                        h = int(remaining.total_seconds() // 3600)
                        m = int((remaining.total_seconds() % 3600) // 60)
                        s = int(remaining.total_seconds() % 60)
                        status = f"⛔ حظر: {h}س {m}د {s}ث"
                    else:
                        status = "✅ حر"
                        self.account_status[phone] = {"banned": False}
                else:
                    status = "✅ حر"
                lines.append(f"📱 {phone} → {status}")
            btns = [[Button.text("↩️ رجوع")]]
            await event.reply("\n".join(lines), buttons=btns)

        elif text == "📱 حساب حالي":
            if self.user_account_ready:
                me = await self.user_client.get_me()
                await event.reply(
                    f"✅ {me.first_name} (@{me.username})\n🆔 `{me.id}`"
                )
            else:
                self.waiting_for = 'phone'
                await event.reply("❌ لا يوجد حساب. أدخل رقم:")

        elif text == "📊 الحالة":
            await event.reply(self._status_text())

        elif text == "🛑 إيقاف الكل":
            await self.full_stop()
            await event.reply(
                "🛑 **تم إيقاف كلش.**\n"
                "✅ كل العمليات متوقفة\n"
                "✅ الحسابات مقفولة\n"
                "✅ الحالة ممسوحة"
            )

        elif text == "🗑️ مسح الجلسات":
            sessions = load_sessions()
            if not sessions:
                await event.reply("❌ ما فيش جلسات.")
                return
            save_sessions({})
            self.account_status = {}
            await event.reply(f"🗑️ تم مسح {len(sessions)} جلسة.")

        elif text == "↩️ رجوع":
            await event.reply("↩️ تم الرجوع.")

        elif text.startswith("📱 +"):
            phone = text.replace("📱 ", "").strip()
            if phone in load_sessions():
                result_type, data = await self.login_with_phone(phone)
                if result_type == "cached":
                    me = data
                    await event.reply(
                        f"✅ **تم اختيار الحساب:**\n"
                        f"👤 {me.first_name} (@{me.username})\n"
                        f"🆔 `{me.id}`"
                    )
                else:
                    await event.reply(f"❌ {data}")
            else:
                await event.reply("❌ الجلسة ما لقيتهاش.")

    # ─── Commands ───
    async def handle_commands(self):
        @self.bot_client.on(events.NewMessage(pattern='/start'))
        async def start_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            sessions = load_sessions()
            btns = [
                [Button.text("➕ إضافة حساب")],
                [Button.text("👥 جميع الحسابات")],
                [Button.text("📱 حساب حالي")],
                [Button.text("📊 الحالة")],
                [Button.text("🛑 إيقاف الكل")],
                [Button.text("🗑️ مسح الجلسات")],
            ]
            if sessions:
                btns.append([Button.text(f"💾 {len(sessions)} جلسة محفوظة")])
            await event.reply(
                "👋 **مرحباً!**\n\n🖥️ IP: "
                f"{self.get_local_ip()}\n\n📌 اختر:",
                buttons=btns
            )

        @self.bot_client.on(events.NewMessage(pattern='/help'))
        async def help_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            await event.reply(
                "📖 **الأوامر:**\n\n"
                "/add_account - إضافة حساب\n"
                "/accounts - جميع الحسابات\n"
                "/use_account - حساب حالي\n"
                "/set_target - مجموعة الهدف\n"
                "/set_source - مجموعة المصدر\n"
                "/start_adding - بدء الإضافة\n"
                "/stop - إيقاف كلش\n"
                "/clear_sessions - مسح الجلسات\n"
                "/status - الحالة"
            )

        # ─── Main message handler ───
        @self.bot_client.on(events.NewMessage)
        async def on_message(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            text = (event.text or "").strip()

            # ━━ أولاً: الأزرار (أولوية قصوى) ━━
            BUTTONS = {
                "➕ إضافة حساب", "👥 جميع الحسابات", "📱 حساب حالي",
                "📊 الحالة", "🛑 إيقاف الكل", "🗑️ مسح الجلسات", "↩️ رجوع"
            }
            if text in BUTTONS or text.startswith("📱 +"):
                await self._handle_buttons(event, text)
                return

            # ━━ تانيا: waiting_for ━━
            if self.waiting_for == 'phone':
                if text.startswith('+') and text[1:].isdigit():
                    self.waiting_for = None
                    await event.reply(f"📱 جاري الدخول: `{text}`")
                    result_type, data = await self.login_with_phone(text)
                    if result_type == "cached":
                        me = data
                        await event.reply(
                            f"✅ **الجلسة محفوظة – دخول مباشر!**\n"
                            f"👤 {me.first_name} (@{me.username})\n"
                            f"🆔 `{me.id}`"
                        )
                    elif result_type == "code":
                        self.waiting_for = 'code'
                        await event.reply("🔑 أدخل رمز التحقق:")
                    else:
                        await event.reply(f"❌ {data}")
                else:
                    await event.reply("❌ رقم غير صالح، مثال: +201234567890")
                return

            if self.waiting_for in ('code', '2fa'):
                if self.waiting_for == 'code':
                    if text.isdigit():
                        self.waiting_for = None
                        await event.reply("🔐 جاري التحقق...")
                        ok, data = await self.complete_login(text)
                        if ok == "2fa":
                            self.waiting_for = '2fa'
                            await event.reply("🔐 أدخل كلمة مرور 2FA:")
                        elif ok:
                            me = data
                            await event.reply(
                                f"✅ **تم الدخول!**\n"
                                f"👤 {me.first_name} (@{me.username})\n"
                                f"🆔 `{me.id}`\n\n"
                                "📌 /set_target ثم /set_source ثم /start_adding"
                            )
                        else:
                            self.waiting_for = 'code'
                            await event.reply(f"❌ {data}")
                    else:
                        self.waiting_for = None
                        ok, data = await self.complete_2fa(text)
                        if ok:
                            me = data
                            await event.reply(
                                f"✅ **تم الدخول!**\n"
                                f"👤 {me.first_name} (@{me.username})"
                            )
                        else:
                            self.waiting_for = 'code'
                            await event.reply(f"❌ {data}")
                else:
                    self.waiting_for = None
                    ok, data = await self.complete_2fa(text)
                    if ok:
                        me = data
                        await event.reply(
                            f"✅ **تم الدخول!**\n"
                            f"👤 {me.first_name} (@{me.username})"
                        )
                    else:
                        self.waiting_for = '2fa'
                        await event.reply(f"❌ {data}")
                return

            if self.waiting_for == 'target':
                self.waiting_for = None
                entity = await self.extract_group(text)
                if entity:
                    self.target_entity = entity
                    await event.reply(
                        f"✅ **الهدف:** {entity.title}\n"
                        f"👥 {getattr(entity, 'participants_count', '?')}\n"
                        "📌 /set_source"
                    )
                else:
                    self.waiting_for = 'target'
                    await event.reply("❌ رابط غير صالح")
                return

            if self.waiting_for == 'source':
                self.waiting_for = None
                entity = await self.extract_group(text)
                if entity:
                    self.source_entity = entity
                    await event.reply(
                        f"✅ **المصدر:** {entity.title}\n"
                        "📌 /start_adding"
                    )
                else:
                    self.waiting_for = 'source'
                    await event.reply("❌ رابط غير صالح")
                return

        # ─── Slash commands ───
        @self.bot_client.on(events.NewMessage(pattern='/add_account'))
        async def add_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            self.waiting_for = 'phone'
            await event.reply("📱 أدخل رقم الهاتف (+201234567890):")

        @self.bot_client.on(events.NewMessage(pattern='/accounts'))
        async def accounts_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            sessions = load_sessions()
            if not sessions:
                await event.reply("❌ ما فيش جلسات محفوظة.")
                return
            lines = []
            for phone in sessions:
                st = self.account_status.get(phone, {})
                if st.get("banned") and st.get("ban_end"):
                    remaining = st["ban_end"] - datetime.now()
                    if remaining.total_seconds() > 0:
                        h = int(remaining.total_seconds() // 3600)
                        m = int((remaining.total_seconds() % 3600) // 60)
                        s = int(remaining.total_seconds() % 60)
                        status = f"⛔ حظر: {h}س {m}د {s}ث"
                    else:
                        status = "✅ حر"
                else:
                    status = "✅ حر"
                lines.append(f"📱 {phone} → {status}")
            await event.reply("\n".join(lines))

        @self.bot_client.on(events.NewMessage(pattern='/use_account'))
        async def use_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            if self.user_account_ready:
                me = await self.user_client.get_me()
                await event.reply(
                    f"✅ {me.first_name} (@{me.username})\n🆔 `{me.id}`"
                )
            else:
                self.waiting_for = 'phone'
                await event.reply("❌ لا يوجد. أدخل رقم:")

        @self.bot_client.on(events.NewMessage(pattern='/set_target'))
        async def set_target(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            if not self.user_account_ready:
                await event.reply("❌ أضف حساب أولاً")
                return
            self.waiting_for = 'target'
            await event.reply("🔗 أرسل رابط المجموعة المستهدفة:")

        @self.bot_client.on(events.NewMessage(pattern='/set_source'))
        async def set_source(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            if not self.user_account_ready:
                await event.reply("❌ أضف حساب أولاً")
                return
            self.waiting_for = 'source'
            await event.reply("🔗 أرسل رابط مجموعة المصدر:")

        @self.bot_client.on(events.NewMessage(pattern='/start_adding'))
        async def start_adding(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            if not self.user_account_ready:
                await event.reply("❌ أضف حساب أولاً")
                return
            if not self.target_entity or not self.source_entity:
                await event.reply("❌ عيّن المجموعتين أولاً")
                return
            if self.is_processing:
                await event.reply("⚠️ عملية جارية – /stop أولاً")
                return

            self.is_processing = True
            await event.reply(
                f"[+] المصدر: {self.source_entity.title}\n"
                f"🔹 الهدف: {self.target_entity.title}\n"
                "⏳ جاري جمع الأعضاء..."
            )
            users = await self.collect_users()
            if not users:
                await event.reply("❌ لا يوجد أعضاء")
                self.is_processing = False
                return

            await event.reply(f"✅ {len(users)} عضو – جاري الإضافة...")
            added, failed = await self.add_members_fast()
            self.is_processing = False
            rate = added / (added + failed) * 100 if (added + failed) else 0
            await event.reply(
                f"✅ **تم!**\n"
                f"✅ نجاح: {added}\n"
                f"❌ فشل: {failed}\n"
                f"📊 نسبة: {rate:.1f}%"
            )

        @self.bot_client.on(events.NewMessage(pattern='/stop'))
        async def stop_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            await self.full_stop()
            await event.reply(
                "🛑 **تم إيقاف كلش.**\n"
                "✅ كل العمليات متوقفة\n"
                "✅ الحسابات مقفولة\n"
                "✅ الحالة ممسوحة"
            )

        @self.bot_client.on(events.NewMessage(pattern='/clear_sessions'))
        async def clear_sessions_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            sessions = load_sessions()
            if not sessions:
                await event.reply("❌ ما فيش جلسات.")
                return
            save_sessions({})
            self.account_status = {}
            await event.reply(f"🗑️ تم مسح {len(sessions)} جلسة.")

        @self.bot_client.on(events.NewMessage(pattern='/status'))
        async def status_cmd(event):
            if event.sender_id != ALLOWED_USER_ID:
                return
            await event.reply(self._status_text())

    def _status_text(self):
        t = self.target_entity.title if self.target_entity else "❌"
        s = self.source_entity.title if self.source_entity else "❌"
        ban = ""
        if self.is_banned and self.ban_end_time:
            ban = f"\n⏳ حظر حتى: {self.ban_end_time.strftime('%H:%M:%S')}"
        sessions_count = len(load_sessions())
        return (
            f"📊 **الحالة**\n\n"
            f"🖥️ IP: {self.get_local_ip()}\n"
            f"👤 حساب: {'✅' if self.user_account_ready else '❌'}\n"
            f"💾 جلسات محفوظة: {sessions_count}\n"
            f"🎯 هدف: {t}\n"
            f"📡 مصدر: {s}\n"
            f"👥 مجمّعين: {len(self.active_users)}\n"
            f"🔄 معالجة: {'جاري' if self.is_processing else 'متوقف'}\n"
            f"⛔ حظر: {'✅' if self.is_banned else '❌'}{ban}"
        )

    async def run(self):
        print("=" * 50)
        print("🤖 Telegram Controller Bot")
        print("=" * 50)
        if not await self.start_bot():
            print("[✗] فشل تشغيل البوت")
            return
        await self.handle_commands()
        print(f"[✓] جاهز | IP: {self.get_local_ip()}")
        await self.bot_client.run_until_disconnected()


if __name__ == "__main__":
    try:
        bot = TelegramControllerBot()
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        print("\n[!] تم الإيقاف")
    except Exception as e:
        print(f"[✗] {e}")   
