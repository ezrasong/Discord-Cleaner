import asyncio
import datetime
import time
import threading
import keyring
import tkinter as tk
import ttkbootstrap as tb
from ttkbootstrap import ttk
from ttkbootstrap.constants import *
from ttkbootstrap.widgets import DateEntry
from tkinter import messagebox

try:
    import discord  # discord.py-self
except ImportError:
    print("Please install discord.py-self: pip install discord.py-self")
    exit(1)

# ——————————————————————————————————————————————————————————————
# Configuration
# ——————————————————————————————————————————————————————————————
MAX_IN_WINDOW = 20        # max deletes in WINDOW_SECONDS
WINDOW_SECONDS = 60       # sliding window length (seconds)
recent_deletes = []       # timestamps of recent deletions

KEYRING_SERVICE = "DiscordCleaner"
TOKEN_KEY = "token"

# ——————————————————————————————————————————————————————————————
# Discord Client Setup (self-bot) WITHOUT Intents
# ——————————————————————————————————————————————————————————————
class MyClient(discord.Client):
    async def on_ready(self):
        print(f"Logged in as {self.user} (ID: {self.user.id})")

def start_client(token: str):
    global client, loop
    # No 'intents' argument needed for discord.py-self
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    client = MyClient()
    try:
        loop.run_until_complete(client.start(token))
    except Exception as e:
        print(f"[Discord] Failed to start client: {e}")

def run_coro(coro):
    return asyncio.run_coroutine_threadsafe(coro, loop).result()

# ——————————————————————————————————————————————————————————————
# Rate-Limit Helper
# ——————————————————————————————————————————————————————————————
def throttle_window():
    """
    Ensures we don’t do more than MAX_IN_WINDOW deletes per WINDOW_SECONDS.
    Simple sliding-window: pop old timestamps, then if we’re over the limit, sleep.
    """
    now = time.time()
    # remove timestamps older than WINDOW_SECONDS
    while recent_deletes and (now - recent_deletes[0]) > WINDOW_SECONDS:
        recent_deletes.pop(0)
    if len(recent_deletes) >= MAX_IN_WINDOW:
        wait = WINDOW_SECONDS - (now - recent_deletes[0])
        time.sleep(wait)

# ——————————————————————————————————————————————————————————————
# “Scan Only” (Two-Pass) Coroutine — Live Progress
# ——————————————————————————————————————————————————————————————
async def count_and_report(
    guild_id: int,
    channel_id: int,
    after_dt: datetime.datetime | None = None,
    before_dt: datetime.datetime | None = None,
    cancel_event: threading.Event | None = None,
    progress=None
) -> int:
    """
    1) Pass-1: Iterate through channel.history(...) to count total messages, calling
       progress(interim_count, interim_total, 0) every message so the UI sees “x / …” live.
    2) Pass-2: Iterate again to count only YOUR messages, calling progress(done, total, pct)
       so the scan bar moves from 0→100%. Returns how many of your messages were found.
    """
    guild = client.get_guild(guild_id)
    if not guild:
        return 0
    channel = guild.get_channel(channel_id)
    if not isinstance(channel, discord.TextChannel):
        return 0

    # ——— Pass 1: Estimate total with live interim updates ———
    total_est = 0
    interim_count = 0

    try:
        async for _ in channel.history(
            limit=None,
            after=after_dt,
            before=before_dt,
            oldest_first=False
        ):
            if cancel_event and cancel_event.is_set():
                return 0
            total_est += 1
            interim_count += 1
            if progress:
                # Show “interim_count / interim_total” while bar stays at 0%
                progress(interim_count, total_est, 0)
    except Exception:
        total_est = 0

    # If there are no messages in the date range:
    if total_est == 0:
        if progress:
            progress(0, 0, 100)
        return 0

    # ——— Pass 2: Count only MY messages, updating “done/total” live ———
    your_count = 0
    checked = 0

    async for msg in channel.history(
        limit=None,
        after=after_dt,
        before=before_dt,
        oldest_first=False
    ):
        if cancel_event and cancel_event.is_set():
            break
        checked += 1
        if msg.author.id == client.user.id:
            your_count += 1
        if progress:
            pct = (checked / total_est) * 100
            progress(checked, total_est, pct)
        del msg

    return your_count

# ——————————————————————————————————————————————————————————————
# “Stream-Delete” Coroutine (Batches of 100) — Live Progress
# ——————————————————————————————————————————————————————————————
async def stream_delete(
    guild_id: int,
    channel_id: int,
    after_dt: datetime.datetime | None = None,
    before_dt: datetime.datetime | None = None,
    cancel_event: threading.Event | None = None,
    progress=None
) -> int:
    """
    1) Count total messages in the date range (for progress).
    2) Page through in batches of 100 (newest_first=False), setting `new_cursor = batch[-1].id`
       BEFORE deleting anything. Then delete each of your messages (with try/except for 404).
    3) Call progress(done, total, pct) every iteration so the delete bar moves live.
    Returns how many messages actually deleted.
    """
    guild = client.get_guild(guild_id)
    if not guild:
        return 0
    channel = guild.get_channel(channel_id)
    if not isinstance(channel, discord.TextChannel):
        return 0

    me = client.user.id
    deleted = 0
    checked = 0
    total_est = 0

    # ——— Pass 1: Count total messages in range ———
    try:
        async for _ in channel.history(
            limit=None,
            after=after_dt,
            before=before_dt,
            oldest_first=False
        ):
            total_est += 1
    except Exception:
        total_est = 0

    if total_est == 0:
        if progress:
            progress(0, 0, 100)
        return 0

    # ——— Pass 2: Delete in batches of 100, updating progress ———
    last_id = None

    while True:
        if cancel_event and cancel_event.is_set():
            break

        params = {
            "limit": 100,
            "after": after_dt,
            "oldest_first": False
        }
        if last_id:
            params["before"] = last_id
        elif before_dt:
            params["before"] = before_dt

        try:
            batch = [m async for m in channel.history(**params)]
        except Exception:
            break

        if not batch:
            break

        # Set cursor BEFORE deleting, so next fetch is “older than batch[-1].id”
        new_cursor = batch[-1].id

        for m in batch:
            if cancel_event and cancel_event.is_set():
                break

            checked += 1
            if m.author.id == me:
                throttle_window()
                try:
                    await m.delete()
                except discord.NotFound:
                    # Already deleted or never existed
                    pass
                except discord.Forbidden:
                    # No permission (unlikely if you can read history)
                    pass
                except Exception:
                    pass
                else:
                    deleted += 1

                # Basic 1-second pause to avoid hitting rate limits too hard
                await asyncio.sleep(1)

            if progress:
                pct = (checked / total_est) * 100
                progress(checked, total_est, pct)

            del m

        last_id = new_cursor
        if cancel_event and cancel_event.is_set():
            break

    return deleted

# ——————————————————————————————————————————————————————————————
# Main GUI Application
# ——————————————————————————————————————————————————————————————
class App:
    def __init__(self, root: tb.Window):
        self.root = root
        root.title("Discord Cleaner")
        root.geometry("800x700")
        root.rowconfigure(7, weight=1)
        root.columnconfigure(0, weight=1)

        self.style = tb.Style(theme="superhero")
        self._make_token_frame()
        self.status = ttk.Label(root, text="Not logged in", anchor="w")
        self.status.grid(row=1, column=0, sticky="ew", padx=20, pady=(10, 0))

        self._make_guild_frame()
        self._make_channel_frame()
        self._make_date_frame()
        self._make_buttons()

        self.result_label = ttk.Label(root, text="", anchor="w")
        self.result_label.grid(row=6, column=0, sticky="ew", padx=20, pady=(10, 0))

        self._make_log_area()
        self._make_status_bars()

        self.cancel_scan_evt = threading.Event()
        self.cancel_del_evt = threading.Event()

    def _make_token_frame(self):
        frame = ttk.LabelFrame(self.root, text="Discord Token", padding=(10, 10))
        frame.grid(row=0, column=0, sticky="ew", padx=20, pady=(20, 0))
        frame.columnconfigure(0, weight=1)
        frame.columnconfigure(1, weight=0)
        frame.columnconfigure(2, weight=0)

        self.token_entry = ttk.Entry(frame, show="*", width=40)
        self.token_entry.grid(row=0, column=0, sticky="ew", padx=(0, 5))

        self.save_var = tk.BooleanVar(value=False)
        cb = ttk.Checkbutton(frame, text="Save Token", variable=self.save_var)
        cb.grid(row=0, column=1, padx=(0, 5))

        stored = keyring.get_password(KEYRING_SERVICE, TOKEN_KEY)
        if stored:
            self.token_entry.insert(0, stored)
            self.save_var.set(True)

        self.login_btn = ttk.Button(frame, text="Login", command=self.login, bootstyle=SUCCESS)
        self.login_btn.grid(row=0, column=2, padx=(5, 0))

    def _make_guild_frame(self):
        frame = ttk.LabelFrame(self.root, text="Select Guild", padding=(10, 10))
        frame.grid(row=2, column=0, sticky="ew", padx=20, pady=(10, 0))
        frame.columnconfigure(0, weight=1)

        self.guild_combo = ttk.Combobox(frame, state="readonly", values=[])
        self.guild_combo.grid(row=0, column=0, sticky="ew")
        self.guild_combo.bind("<<ComboboxSelected>>", lambda e: self.load_channels())

    def _make_channel_frame(self):
        frame = ttk.LabelFrame(self.root, text="Select Channel", padding=(10, 10))
        frame.grid(row=3, column=0, sticky="ew", padx=20, pady=(10, 0))
        frame.columnconfigure(0, weight=1)

        self.channel_combo = ttk.Combobox(frame, state="readonly", values=[])
        self.channel_combo.grid(row=0, column=0, sticky="ew")

    def _make_date_frame(self):
        frame = ttk.LabelFrame(self.root, text="Date Filters", padding=(10, 10))
        frame.grid(row=4, column=0, sticky="ew", padx=20, pady=(10, 0))
        frame.columnconfigure(1, weight=1)

        ttk.Label(frame, text="After:").grid(row=0, column=0, sticky="e", padx=(0, 5))
        self.after_entry = DateEntry(frame, width=25, bootstyle=SECONDARY, dateformat="%Y-%m-%d")
        self.after_entry.grid(row=0, column=1, sticky="ew", pady=(0, 5))

        ttk.Label(frame, text="Before:").grid(row=1, column=0, sticky="e", padx=(0, 5))
        self.before_entry = DateEntry(frame, width=25, bootstyle=SECONDARY, dateformat="%Y-%m-%d")
        self.before_entry.grid(row=1, column=1, sticky="ew")

    def _make_buttons(self):
        frame = ttk.Frame(self.root)
        frame.grid(row=5, column=0, pady=(20, 0), padx=20, sticky="ew")
        frame.columnconfigure(0, weight=1)
        frame.columnconfigure(1, weight=1)
        frame.columnconfigure(2, weight=1)
        frame.columnconfigure(3, weight=1)

        self.scan_btn = ttk.Button(
            frame, text="Scan", state="disabled", command=self.scan_messages, bootstyle=INFO
        )
        self.scan_btn.grid(row=0, column=0, padx=(0, 5))

        self.cancel_scan_btn = ttk.Button(
            frame, text="Cancel Scan", state="disabled", command=self.cancel_scan, bootstyle=WARNING
        )
        self.cancel_scan_btn.grid(row=0, column=1, padx=(5, 5))

        self.delete_btn = ttk.Button(
            frame, text="Delete", state="disabled", command=self.delete_messages, bootstyle=DANGER
        )
        self.delete_btn.grid(row=0, column=2, padx=(5, 5))

        self.cancel_del_btn = ttk.Button(
            frame, text="Cancel Delete", state="disabled", command=self.cancel_delete, bootstyle=WARNING
        )
        self.cancel_del_btn.grid(row=0, column=3)

    def _make_log_area(self):
        frame = ttk.Frame(self.root)
        frame.grid(row=7, column=0, sticky="nsew", padx=20, pady=(10, 20))
        frame.rowconfigure(0, weight=1)
        frame.columnconfigure(0, weight=1)

        self.log_text = tk.Text(frame, height=10, state="disabled", wrap="word", bg="#2e2e2e", fg="white")
        sb = ttk.Scrollbar(frame, orient="vertical", command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=sb.set)

        self.log_text.grid(row=0, column=0, sticky="nsew")
        sb.grid(row=0, column=1, sticky="ns")

    def _make_status_bars(self):
        """
        One parent frame holds both progress bars so they remain equal width.
        """
        container = ttk.Frame(self.root)
        container.grid(row=8, column=0, rowspan=2, sticky="nsew", padx=20, pady=(0, 10))
        container.rowconfigure(0, weight=1)
        container.rowconfigure(1, weight=1)
        container.columnconfigure(0, weight=1)
        container.columnconfigure(1, weight=0)

        # --- Scan bar ---
        self.scan_var = tk.DoubleVar(value=0)
        self.scan_bar = ttk.Progressbar(
            container, variable=self.scan_var, maximum=100, bootstyle="primary-striped"
        )
        self.scan_bar.grid(row=0, column=0, sticky="ew", padx=(0, 10), pady=(0, 5))

        self.scan_label = ttk.Label(container, text="Ready to scan")
        self.scan_label.grid(row=0, column=1, sticky="e")

        # --- Delete bar ---
        self.del_var = tk.DoubleVar(value=0)
        self.del_bar = ttk.Progressbar(
            container, variable=self.del_var, maximum=100, bootstyle="success-striped"
        )
        self.del_bar.grid(row=1, column=0, sticky="ew", padx=(0, 10))

        self.del_label = ttk.Label(container, text="Ready to delete")
        self.del_label.grid(row=1, column=1, sticky="e")

    def log(self, msg: str):
        self.log_text.configure(state="normal")
        self.log_text.insert("end", f"{msg}\n")
        self.log_text.configure(state="disabled")
        self.log_text.see("end")

    def login(self):
        token = self.token_entry.get().strip()
        if not token:
            messagebox.showerror("Error", "Please enter your token.")
            return
        if self.save_var.get():
            keyring.set_password(KEYRING_SERVICE, TOKEN_KEY, token)
        else:
            try:
                keyring.delete_password(KEYRING_SERVICE, TOKEN_KEY)
            except keyring.errors.PasswordDeleteError:
                pass

        self.status.config(text="Connecting…")
        self.login_btn.config(state="disabled")
        self.log("[GUI] Starting Discord client…")
        threading.Thread(target=start_client, args=(token,), daemon=True).start()
        self.root.after(500, self.check_ready)

    def check_ready(self):
        global client
        if client and client.is_ready():
            self.status.config(text=f"Logged in as {client.user}")
            guilds = [g.name for g in client.guilds]
            self.guild_combo.config(values=guilds, state="readonly")
            self.log("[GUI] Client ready; guild list loaded.")
        else:
            self.root.after(500, self.check_ready)

    def load_channels(self):
        idx = self.guild_combo.current()
        if idx < 0:
            return
        g = client.guilds[idx]
        names = [c.name for c in g.text_channels]
        self.channel_combo.config(values=names, state="readonly")
        self.channel_combo.set("")
        self.scan_btn.config(state="normal")
        self.log(f"[GUI] Loaded channels for '{g.name}'.")

    def scan_messages(self):
        idx_g = self.guild_combo.current()
        idx_c = self.channel_combo.current()
        if idx_g < 0 or idx_c < 0:
            messagebox.showerror("Error", "Pick a guild and channel first.")
            return
        g = client.guilds[idx_g]
        ch = g.text_channels[idx_c]

        after_s = self.after_entry.entry.get().strip()
        before_s = self.before_entry.entry.get().strip()
        aft = None
        bef = None
        if after_s:
            try:
                aft = datetime.datetime.fromisoformat(after_s)
            except ValueError:
                messagebox.showerror("Error", "Bad 'After' date.")
                return
        if before_s:
            try:
                bef = datetime.datetime.fromisoformat(before_s)
            except ValueError:
                messagebox.showerror("Error", "Bad 'Before' date.")
                return

        self.status.config(text="Estimating messages…")
        self.log(f"[GUI] Estimating messages in #{ch.name}…")
        self.scan_btn.config(state="disabled")
        self.cancel_scan_btn.config(state="normal")

        def progress_callback(done, total, pct):
            self.root.after(0, lambda: self.update_scan(done, total, pct))

        def task():
            try:
                count = run_coro(
                    count_and_report(
                        g.id,
                        ch.id,
                        aft,
                        bef,
                        cancel_event=self.cancel_scan_evt,
                        progress=progress_callback
                    )
                )
                self.root.after(0, lambda c=count: self.finish_scan(c))
            except Exception as e:
                self.root.after(0, lambda e=e: self.scan_error(e))

        threading.Thread(target=task, daemon=True).start()

    def update_scan(self, done: int, total: int, pct: float):
        if total == 0:
            self.scan_label.config(text=f"{done} / …")
            self.scan_var.set(0)
        else:
            self.scan_label.config(text=f"{done} / {total}")
            self.scan_var.set(pct)

    def finish_scan(self, count: int):
        self.result_label.config(text=f"Found {count} message{'s' if count != 1 else ''} to delete.")
        self.delete_btn.config(state="normal" if count > 0 else "disabled")
        self.status.config(text="Scan complete.")
        self.log(f"[GUI] Scan done: {count} message{'s' if count != 1 else ''}.")
        self.cancel_scan_btn.config(state="disabled")
        self.scan_label.config(text="Scan complete")
        self.scan_var.set(0)
        self.scan_btn.config(state="normal")

    def scan_error(self, error):
        self.status.config(text="Error during scan.")
        messagebox.showerror("Error", f"Scan failed: {error}")
        self.cancel_scan_btn.config(state="disabled")
        self.scan_btn.config(state="normal")
        self.scan_label.config(text="Scan error")
        self.scan_var.set(0)

    def cancel_scan(self):
        self.cancel_scan_evt.set()
        self.log("[GUI] Scan canceled by user.")
        self.status.config(text="Scan canceled.")
        self.cancel_scan_btn.config(state="disabled")
        self.scan_label.config(text="Scan canceled")

    def delete_messages(self):
        idx_g = self.guild_combo.current()
        idx_c = self.channel_combo.current()
        if idx_g < 0 or idx_c < 0:
            messagebox.showerror("Error", "Pick a guild and channel first.")
            return
        g = client.guilds[idx_g]
        ch = g.text_channels[idx_c]

        after_s = self.after_entry.entry.get().strip()
        before_s = self.before_entry.entry.get().strip()
        aft = None
        bef = None
        if after_s:
            try:
                aft = datetime.datetime.fromisoformat(after_s)
            except ValueError:
                messagebox.showerror("Error", "Bad 'After' date.")
                return
        if before_s:
            try:
                bef = datetime.datetime.fromisoformat(before_s)
            except ValueError:
                messagebox.showerror("Error", "Bad 'Before' date.")
                return

        self.cancel_del_evt.clear()
        self.cancel_del_btn.config(state="normal")
        self.delete_btn.config(state="disabled")

        self.status.config(text="Deleting…")
        self.log("[GUI] Deletion started…")

        def progress_callback(done, total, pct):
            self.root.after(0, lambda: self.update_delete(done, total, pct))

        def task():
            try:
                deleted = run_coro(
                    stream_delete(
                        g.id,
                        ch.id,
                        aft,
                        bef,
                        cancel_event=self.cancel_del_evt,
                        progress=progress_callback
                    )
                )
                self.log(f"[GUI] Deleted {deleted} message{'s' if deleted != 1 else ''}.")
                self.status.config(text="Delete complete.")
                messagebox.showinfo("Done", f"Deleted {deleted} message{'s' if deleted != 1 else ''}.")
            except Exception as e:
                self.log(f"[GUI] Error during delete: {e}")
                messagebox.showerror("Error", f"Delete failed: {e}")
                self.status.config(text="Error during delete.")
            finally:
                self.del_var.set(0)
                self.del_label.config(text="Ready to delete")
                self.cancel_del_btn.config(state="disabled")
                self.delete_btn.config(state="normal")

        threading.Thread(target=task, daemon=True).start()

    def update_delete(self, done: int, total: int, pct: float):
        self.del_var.set(pct)
        self.del_label.config(text=f"{done} / {total}")

    def cancel_delete(self):
        self.cancel_del_evt.set()
        self.log("[GUI] Deletion canceled by user.")
        self.status.config(text="Delete canceled.")
        self.cancel_del_btn.config(state="disabled")
        self.del_label.config(text="Delete canceled")

def main():
    root = tb.Window(themename="superhero")
    root.minsize(600, 550)
    app = App(root)
    root.mainloop()
    try:
        if client and client.is_ready():
            asyncio.run_coroutine_threadsafe(client.close(), loop)
    except Exception:
        pass

if __name__ == "__main__":
    client: MyClient | None = None
    loop: asyncio.AbstractEventLoop | None = None
    main()
